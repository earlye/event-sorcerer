(ns event-sorcerer.jepsen.client
  "The workload's client. A :write publishes one event to one topic with POST /events/v1/{group},
  following not-the-leader answers and retrying an indeterminate attempt with the same es-id. A
  :write-row does the same for one row of the projection type, with `es-consensus: required` or
  `es-consensus: bypass` according to its :mode. A :read returns the ids of every topic, in the
  order that this node stores them, and the body length of each; a final read also returns the
  ids and body lengths of the projection type. A read marked :final (after the last heal) tries
  for up to a minute; any other read is one attempt, and a node that is down, paused or
  partitioned makes it :fail, which is no violation. :peek is a read of the topics that makes
  one quick attempt, aimed at config/catch-up-target, for reading during a checkpoint transfer.
  A :metrics means one of two things. In membership mode it polls every node's
  /cluster/{group}/metrics and records the reduced answers in the history, for the membership
  checks. Otherwise, in the checkpoint scenarios, it reports the checkpoint and purge indexes of
  this node's log."
  (:require [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]
            [event-sorcerer.jepsen.http :as http]
            [event-sorcerer.jepsen.membership :as membership]
            [jepsen.client :as client])
  (:import (java.net ConnectException URI)))

(def read-timeout-ms "How long one read of one topic may take during the run." 3000)
(def final-read-timeout-ms
  "How long one read of one topic may take after the last heal. It is long because a topic that
  holds large entries is several MiB."
  30000)

(def attempt-timeout-ms "How long one HTTP attempt may take, for a small body." 3000)
(def write-deadline-ms "How long one write keeps trying before it gives up, for a small body." 15000)

(defn- extra-ms
  "Extra time that a body of `size` bytes needs: 5 ms per KiB, about 5 s for a MiB. Sending and
  replicating a large entry takes longer than the base timeout, and a timeout that is too short
  would turn every large write into a retry. A small body gets none."
  [size]
  (quot (or size 0) 200))

(defn now-ms [] (System/currentTimeMillis))

(defn parse-outcome
  "The es-outcome of the first part of a publish response: applied, duplicate or rejected."
  [body]
  (second (re-find #"(?mi)^es-outcome:\s*(\w+)" body)))

(defn parse-ids
  "The es-id of every part of a topic read, in the order that the node returned them."
  [body]
  (mapv second (re-seq #"(?mi)^es-id:\s*([0-9a-fA-F-]{36})" body)))

(defn parse-body-lengths
  "A map of id to body length for a topic read, for the writes that `config/payload` made: a body
  is a line holding an id, or an id, a colon and `x`s. A part's header lines cannot match,
  because no header name is 36 hex digits."
  [body]
  (into {}
        (map (fn [[_ id colon xs]] [id (+ config/id-length (count colon) (count xs))]))
        (re-seq #"(?m)^([0-9a-fA-F-]{36})(:?)(x*)\r?$" body)))

(defn publish-headers
  "The request headers for `value`. A value with a :mode is an upsert of one row of the optional
  projection type, with `es-consensus` set to that mode. Every row is a new entity at source
  index 1, so the ordering guard never skips one. Any other value is a `jepsen.appended` event whose
  es-ttl is its :ttl, an ISO 8601 duration such as \"PT20S\", or \"null\" for none."
  [{:keys [topic id mode ttl]}]
  (if mode
    {"es-event-kind"   "projection-entry.upserted"
     "es-id"           id
     "es-topic"        topic
     "es-source-index" "1"
     "es-consensus"    (name mode)
     "content-type"    "text/plain"}
    {"es-event-kind" "jepsen.appended"
     "es-id"         id
     "es-topic"      topic
     "es-ttl"        (or ttl "null")
     "content-type"  "text/plain"}))

(defn publish
  "One attempt to publish `value` (see `publish-headers`) through `node`. The body is `size` bytes
  long when the value has a :size (see `config/payload`), and the id otherwise."
  [node {:keys [id size] :as value}]
  (http/request :post
                (str (http/base-url node config/port) "/events/v1/" config/group)
                (publish-headers value)
                (config/payload id size)
                (+ attempt-timeout-ms (extra-ms size))))

(defn other-node [test node]
  (rand-nth (or (seq (remove #{node} (:nodes test))) [node])))

(defn write!
  "Publishes until the write is acknowledged, refused, or out of time.

  A 503 means that the node is not the leader and proposed nothing, so it is safe to try elsewhere
  without counting as a retry. A timeout, a reset connection or a 5xx other than 503 leaves it
  unknown whether the entry committed. The write then goes on with the same es-id, and the op is
  marked :retried. If time runs out with the outcome still unknown, the op is :info.

  A 413 means that the body was over --max-bundle-bytes. The node refuses it before proposing
  anything. The op is a :fail with :error :too-large for a write that is over the limit, whatever
  the earlier attempts did. An in-limit write that gets a 413 after an indeterminate attempt is
  :info, as with other 4xx answers. A node may reset the connection while it receives an over-limit
  body, so an exception on an over-limit write is also a :fail :too-large."
  [test op start-node]
  (let [{:keys [size]} (:value op)
        over-limit? (and size (config/over-limit? size))
        deadline (+ (now-ms) write-deadline-ms (* 3 (extra-ms size)))]
    (loop [node start-node
           uncertain? false]
      (if (> (now-ms) deadline)
        (if uncertain?
          (assoc op :type :info :error :timeout :retried true)
          (assoc op :type :fail :error :no-leader))
        (let [result (try (publish node (:value op))
                          (catch ConnectException e {:definitely-not-sent (str e)})
                          (catch InterruptedException e (throw e))
                          (catch Exception e {:unknown (str e)}))
              {:keys [status body location]} result]
          (cond
            (:definitely-not-sent result)
            (do (Thread/sleep 200) (recur (other-node test node) uncertain?))

            (and (:unknown result) over-limit?)
            (assoc op :type :fail :error :too-large :retried uncertain?)

            (:unknown result)
            (do (Thread/sleep 200) (recur (other-node test node) true))

            (= 200 status)
            (let [outcome (parse-outcome body)]
              (case outcome
                ("applied" "duplicate") (assoc op :type :ok :retried uncertain? :outcome outcome)
                "rejected" (assoc op :type :fail :error :rejected :body body)
                (assoc op :type :info :error :unparseable-response :body body)))

            (and (#{307 308} status) location)
            (let [target (.getHost (URI. location))]
              (recur (if (seq target) target (other-node test node)) uncertain?))

            (= 503 status)
            (do (Thread/sleep 200) (recur (other-node test node) uncertain?))

            (= 413 status)
            (assoc op :type (if (and uncertain? (not over-limit?)) :info :fail)
                   :error :too-large :status status :retried uncertain?)

            (<= 400 status 499)
            (assoc op :type (if uncertain? :info :fail) :error :client-error :status status
                   :body body :retried uncertain?)

            :else
            (do (Thread/sleep 200) (recur (other-node test node) true))))))))

(defn read-topic
  "The ids in `topic` as `node` stores them, in order, and the body length of each, as
  {:ids [...] :lengths {id n}}. Throws unless the node answers 200 within `timeout-ms`, which is
  long by default because a topic that holds large entries is several MiB."
  ([node topic] (read-topic node topic 30000))
  ([node topic timeout-ms]
   (let [{:keys [status body]}
         (http/request :get
                       (str (http/base-url node config/port) "/topics/v1/" config/group "/" topic)
                       {} nil timeout-ms)]
     (if (= 200 status)
       {:ids (parse-ids body) :lengths (parse-body-lengths body)}
       (throw (ex-info "topic read failed" {:node node :topic topic :status status}))))))

(defn read-once!
  "One attempt to read every topic from this node, for a read during the run. The read is :fail
  when the node cannot answer, because a read changes nothing, so a failed one is certain not to
  have shown anything."
  [op node]
  (try (assoc op :type :ok
              :value {:node node
                      :topics (into {} (map (fn [t] [t (:ids (read-topic node t read-timeout-ms))]))
                                    config/topics)})
       (catch InterruptedException e (throw e))
       (catch Exception e (assoc op :type :fail :error (str e) :node node))))

(defn read!
  "Reads every topic from this node, trying again up to 30 times, 2 s apart, because right after a heal
  the node may still be catching up. The read timeout is longer than a small topic needs, because
  a topic that holds large entries is several MiB."
  [op node]
  (loop [tries 0]
    (let [result (try {:reads (into {} (map (fn [t] [t (read-topic node t final-read-timeout-ms)]))
                                    (conj config/topics config/projection))}
                      (catch Exception e {:error (str e)}))]
      (cond
        (:reads result)
        (let [reads (:reads result)]
          (assoc op :type :ok
                 :value {:node    node
                         :topics  (update-vals reads :ids)
                         :lengths (update-vals reads :lengths)}))
        (< tries 30) (do (Thread/sleep 2000) (recur (inc tries)))
        :else (assoc op :type :fail :error (:error result))))))

(def peek-timeout-ms "How long one topic read of a :peek may take." 1000)

(defn peek!
  "Reads every topic once from the catching-up node, or from this client's own node when no
  scenario has named one. The value's :target? says whether a scenario had named one yet.
  Nothing is retried: a node that is paused or has no leader just fails the op, and the checker
  looks only at the peeks that succeeded."
  [op node]
  (let [named  @config/catch-up-target
        target (or named node)]
    (try (assoc op :type :ok
                :value {:node    target
                        :target? (some? named)
                        :topics (into {} (map (fn [t] [t (:ids (read-topic target t peek-timeout-ms))]))
                                      config/topics)})
         (catch InterruptedException e (throw e))
         (catch Exception e (assoc op :type :fail :error (str e))))))

(defn summarize-metrics
  "The indexes that the checkpoint precondition uses, from a node's /cluster/{group}/metrics map:
  {:snapshot :purged :last-applied}, each an index or nil."
  [m]
  {:snapshot     (es-db/log-index (:snapshot m))
   :purged       (es-db/log-index (:purged m))
   :last-applied (es-db/log-index (:last_applied m))})

(defn metrics!
  "Reads this node's checkpoint and purge indexes, trying again for up to a minute."
  [op node]
  (loop [tries 0]
    (let [m (es-db/metrics node)]
      (cond
        m (assoc op :type :ok :value (assoc (summarize-metrics m) :node node))
        (< tries 30) (do (Thread/sleep 2000) (recur (inc tries)))
        :else (assoc op :type :fail :error :no-metrics)))))

(defrecord Client [node]
  client/Client
  (open! [this _test node] (assoc this :node node))
  (setup! [_this _test])
  (invoke! [_this test op]
    (case (:f op)
      (:write :write-row) (write! test op node)
      :read    (if (:final op) (read! op node) (read-once! op node))
      :peek    (peek! op node)
      ;; Membership mode polls every node for the membership checks. The checkpoint scenarios,
      ;; which never run in membership mode, read this node's checkpoint and purge indexes.
      :metrics (if (:membership? test)
                 (assoc op :type :ok :value (membership/poll-nodes (:nodes test)))
                 (metrics! op node))))
  (teardown! [_this _test])
  (close! [_this _test]))

(defn client [] (->Client nil))
