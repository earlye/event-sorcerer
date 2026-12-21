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
  An :ack publishes an ack of a random acknowledged write, for the consumer of that write's
  topic, to es.acks. A :positions reads every consumer's position from es.consumers: a quick
  read from the catching-up node, or with :final? in its value, a full read of es.acks and
  es.consumers from this node. A :metrics means one of two things. In membership mode it polls
  every node's /cluster/{group}/metrics and records the reduced answers in the history, for the
  membership checks. Otherwise, in the checkpoint scenarios, it reports the checkpoint and purge
  indexes of this node's log. In the chain-purge scenario a :read also returns the purge
  completions listed in `es.evict`, and a :cleanup reports this node's /eviction-cleanup state
  once it has settled."
  (:require [cheshire.core :as json]
            [clojure.string :as str]
            [clojure.tools.logging :refer [warn]]
            [event-sorcerer.jepsen.config :as config]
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
  index 1, so the ordering guard never skips one. A value with a :consumer is an `ack` event for
  es.acks, which names the acked event in es-links. A value with a :kind is an event of that kind,
  with no TTL, with an `es-links` header when it has :links (a map of link key to target id) and
  the content type :content-type (text/plain by default): the chain-purge scenario's chain events
  and purge requests. Any other value is a `jepsen.appended` event whose es-ttl is its :ttl, an
  ISO 8601 duration such as \"PT20S\", or \"null\" for none."
  [{:keys [topic id mode ttl consumer acks kind links content-type]}]
  (cond
    mode
    {"es-event-kind"   "projection-entry.upserted"
     "es-id"           id
     "es-topic"        topic
     "es-source-index" "1"
     "es-consensus"    (name mode)
     "content-type"    "text/plain"}

    kind
    (cond-> {"es-event-kind" kind
             "es-id"         id
             "es-topic"      topic
             "es-ttl"        "null"
             "content-type"  (or content-type "text/plain")}
      links (assoc "es-links" (json/generate-string links)))

    consumer
    {"es-event-kind" "ack"
     "es-id"         id
     "es-topic"      config/acks-topic
     "es-consumer"   consumer
     "es-links"      (json/generate-string {"acks" acks})
     "es-ttl"        "null"}

    :else
    {"es-event-kind" "jepsen.appended"
     "es-id"         id
     "es-topic"      topic
     "es-ttl"        (or ttl "null")
     "content-type"  "text/plain"}))

(defn publish
  "One attempt to publish `value` (see `publish-headers`) through `node`. The body is `size` bytes
  long when the value has a :size (see `config/payload`), the value's :body when it has one, and
  the id otherwise. An ack, a value with a :consumer, has an empty body."
  [node {:keys [id size body consumer] :as value}]
  (http/request :post
                (str (http/base-url node config/port) "/events/v1/" config/group)
                (publish-headers value)
                (cond consumer "" body body :else (config/payload id size))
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

(defn parse-completions
  "The purge completions in a read of the es.evict topic, as a map of request id to the `deleted`
  total. A part counts when its kind is events.evict_completed. Progress events and the requests
  themselves are left out."
  [body]
  (into {}
        (keep (fn [part]
                (when (re-find #"(?mi)^es-event-kind:\s*events\.evict_completed\s*$" part)
                  (let [request (second (re-find #"\"request\"\s*:\s*\"([0-9a-fA-F-]+)\"" part))
                        deleted (second (re-find #"\"deleted\"\s*:\s*(\d+)" part))]
                    (when (and request deleted)
                      [request (Long/parseLong deleted)])))))
        (str/split body #"(?m)^--")))

(defn fetch-completions
  "The purge completions that `node` lists in es.evict (see `parse-completions`). Throws unless the
  node answers 200 within `timeout-ms`."
  [node timeout-ms]
  (let [{:keys [status body]}
        (http/request :get
                      (str (http/base-url node config/port) "/topics/v1/" config/group "/"
                           config/evict-topic)
                      {} nil timeout-ms)]
    (if (= 200 status)
      (parse-completions body)
      (throw (ex-info "es.evict read failed" {:node node :status status})))))

(defn read-completions
  "Like `fetch-completions` with a short timeout, but nil when the read fails. A failure is logged
  at warn, because the caller polls and would otherwise see only \"no completion yet\"."
  [node]
  (try (fetch-completions node 3000)
       (catch InterruptedException e (throw e))
       (catch Exception e
         (warn "could not read" config/evict-topic "from" node ":" (str e))
         nil)))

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
  a topic that holds large entries is several MiB. With `chain-purge?` it also reads the chain topic
  and the purge completions in es.evict, and returns them as :evict-completions."
  ([op node] (read! op node false))
  ([op node chain-purge?]
   (loop [tries 0]
     (let [topics (cond-> (conj config/topics config/projection)
                    chain-purge? (conj config/chain-topic))
           result (try (cond-> {:reads (into {} (map (fn [t] [t (read-topic node t final-read-timeout-ms)]))
                                             topics)}
                         chain-purge? (assoc :completions (fetch-completions node final-read-timeout-ms)))
                       (catch Exception e {:error (str e)}))]
       (cond
         (:reads result)
         (let [reads (:reads result)]
           (assoc op :type :ok
                  :value (cond-> {:node    node
                                  :topics  (update-vals reads :ids)
                                  :lengths (update-vals reads :lengths)}
                           chain-purge? (assoc :evict-completions (:completions result)))))
         (< tries 30) (do (Thread/sleep 2000) (recur (inc tries)))
         :else (assoc op :type :fail :error (:error result)))))))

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

(defn note-ackable!
  "Remembers an acknowledged topic write that an :ack may later ack, in config/ack-targets. A write
  with a TTL or a :size is not remembered: an ack of an expired event moves no position, and a
  large write is slow."
  [op done]
  (let [{:keys [topic id ttl size]} (:value done)]
    (when (and (= :write (:f op)) (= :ok (:type done)) (not ttl) (not size))
      (swap! config/ack-targets conj {:topic topic :id id}))))

(defn ack!
  "Acks one acknowledged write for the consumer of its topic, which the :ack op does not name: the
  client picks a random write from config/ack-targets and fills in the op's value as {:topic :acks
  :consumer :id}, where :acks is the acked event's id and :id is the ack's own es-id. The ack is
  published as `write!` publishes a write, so it has the same retries and outcomes. With nothing to
  ack yet, the op is a :fail :no-target, and for a topic with no consumer, a :fail :no-consumer."
  [test op node]
  (let [targets            @config/ack-targets
        {:keys [topic id]} (when (seq targets) (rand-nth targets))
        consumer           (config/consumer-ids topic)]
    (cond
      (nil? id)
      (assoc op :type :fail :error :no-target)

      (nil? consumer)
      (assoc op :type :fail :error :no-consumer)

      :else
      (write! test
              (assoc op :value {:topic    topic
                                :acks     id
                                :consumer consumer
                                :id       (str (java.util.UUID/randomUUID))})
              node))))

(def position-pattern
  "The body of a row of es.consumers: {\"index\":n,\"part\":n}."
  #"\{\s*\"index\"\s*:\s*(\d+)\s*,\s*\"part\"\s*:\s*(\d+)\s*\}")

(defn parse-positions
  "The rows of a read of es.consumers, as a map of consumer id to [index part]. A row is one part
  whose es-id is the consumer and whose body is the position. Throws if the bodies and ids do not
  pair up."
  [body]
  (let [ids       (parse-ids body)
        positions (mapv (fn [[_ i p]] [(parse-long i) (parse-long p)])
                        (re-seq position-pattern body))]
    (when-not (= (count ids) (count positions))
      (throw (ex-info "es.consumers read: rows and positions differ in number"
                      {:ids (count ids) :positions (count positions)})))
    (zipmap (map str/lower-case ids) positions)))

(defn read-consumers
  "Every consumer's position on `node`, as a map of consumer id to [index part]. Throws unless the
  node answers 200 within `timeout-ms`. A node that has applied no ack has no such rows and
  answers with none."
  [node timeout-ms]
  (let [{:keys [status body]}
        (http/request :get
                      (str (http/base-url node config/port) "/topics/v1/" config/group "/"
                           config/consumers-type)
                      {} nil timeout-ms)]
    (if (= 200 status)
      (parse-positions body)
      (throw (ex-info "consumer read failed" {:node node :status status})))))

(defn positions!
  "The final read of consumer positions: this node's es.acks ids, in order, and every consumer's
  position, with the :final? flag that the checker looks for. Tries up to 30 times, 2 s apart, as
  `read!` does. :started-ms and :finished-ms bracket the attempt that succeeded."
  [op node]
  (loop [tries 0]
    (let [started (now-ms)
          result  (try {:acks      (:ids (read-topic node config/acks-topic))
                        :consumers (read-consumers node 30000)}
                       (catch InterruptedException e (throw e))
                       (catch Exception e {:error (str e)}))]
      (if (:error result)
        (if (< tries 30)
          (do (Thread/sleep 2000) (recur (inc tries)))
          (assoc op :type :fail :error (:error result)))
        (assoc op :type :ok
               :value (assoc result :node node :final? true
                             :started-ms started :finished-ms (now-ms)))))))

(defn peek-positions!
  "Reads every consumer's position once, from the catching-up node or from this client's own node
  when no scenario has named one, as `peek!` does for topics. Nothing is retried. The value has
  :started-ms and :finished-ms, which let the checker compare two reads only when one finished
  before the other started."
  [op node]
  (let [named   @config/catch-up-target
        target  (or named node)
        started (now-ms)]
    (try (let [consumers (read-consumers target peek-timeout-ms)]
           (assoc op :type :ok
                  :value {:node target :target? (some? named) :consumers consumers
                          :started-ms started :finished-ms (now-ms)}))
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

(defn summarize-cleanup
  "A node's /cluster/{group}/eviction-cleanup map reduced to what the chain-purge check needs:
  {:purged-through :compact-through :staged-checkpoint :staging-stale? :cleanup-enabled? :settled?}.
  :settled? is true when nothing is staged or stale, the cleanup loop is on, and this node's log is
  purged through `target`. `cleanup!` passes the highest compact_through that any node reports,
  which is also what the checker uses. A nil `target` accepts any purged index. The 1-arity uses
  the node's own compact_through as `target`."
  ([c] (summarize-cleanup c (:compact_through c)))
  ([c target]
   (let [purged (:purged_through c)]
     {:purged-through    purged
      :compact-through   (:compact_through c)
      :staged-checkpoint (:staged_checkpoint c)
      :staging-stale?    (boolean (:staging_stale c))
      :cleanup-enabled?  (boolean (:cleanup_enabled c))
      :settled?          (boolean (and (nil? (:staged_checkpoint c))
                                       (not (:staging_stale c))
                                       (:cleanup_enabled c)
                                       (some? purged)
                                       (or (nil? target) (>= purged target))))})))

(defn- read-cleanups
  "The eviction-cleanup map of every node in `nodes`, nil for a node that does not answer, as a map
  of node to map."
  [nodes]
  (into {} (pmap (fn [n] [n (es-db/eviction-cleanup n)]) nodes)))

(defn cleanup!
  "Reads the eviction-cleanup state of this node until it has settled (see `summarize-cleanup`).
  Each pass also reads every node in `nodes`, and the target is the highest compact_through that
  they report in that pass. The checker judges every node against that same value, because a
  node that is behind reports an older one. Tries again up to 30 times, 2 s apart, because each
  member removes its own log and staging copies on its next purge-loop tick. The value has
  :settled? and :tries. When the node has not settled by then, returns the last state that it
  read, with :settled? false, and logs a warning if its last try got no answer. Returns a :fail
  when the node never answered."
  [op node nodes]
  (loop [tries     0
         last-seen nil]
    (let [states  (read-cleanups (distinct (cons node nodes)))
          target  (some->> (vals states) (keep :compact_through) seq (apply max))
          summary (when-let [c (get states node)]
                    (assoc (summarize-cleanup c target) :node node))
          seen    (or summary last-seen)]
      (cond
        (:settled? summary) (assoc op :type :ok :value (assoc summary :tries (inc tries)))
        (< tries 30)        (do (config/sleep! 2000) (recur (inc tries) seen))
        seen                (do (when-not summary
                                  (warn "eviction-cleanup of" node "did not answer on its last try;"
                                        "reporting the state from an earlier one"))
                                (assoc op :type :ok :value (assoc seen :tries (inc tries))))
        :else               (assoc op :type :fail :error :no-eviction-cleanup)))))

(defrecord Client [node]
  client/Client
  (open! [this _test node] (assoc this :node node))
  (setup! [_this _test])
  (invoke! [_this test op]
    (case (:f op)
      (:write :write-row) (let [done (write! test op node)]
                            (note-ackable! op done)
                            done)
      :ack     (ack! test op node)
      :read    (if (:final op)
                 (read! op node (boolean (:chain-purge? test)))
                 (read-once! op node))
      :cleanup (cleanup! op node (:nodes test))
      :peek    (peek! op node)
      ;; A final :positions is the one with :final? in its value. Any other is a quick read.
      :positions (if (:final? (:value op))
                   (positions! op node)
                   (peek-positions! op node))
      ;; Membership mode polls every node for the membership checks. The checkpoint scenarios,
      ;; which never run in membership mode, read this node's checkpoint and purge indexes.
      :metrics (if (:membership? test)
                 (assoc op :type :ok :value (membership/poll-nodes (:nodes test)))
                 (metrics! op node))))
  (teardown! [_this _test])
  (close! [_this _test]))

(defn client [] (->Client nil))
