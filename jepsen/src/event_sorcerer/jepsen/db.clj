(ns event-sorcerer.jepsen.db
  "Installs, starts, kills and pauses the `api` binary on a node. The binary runs under libfaketime,
  so that event-sorcerer.jepsen.clock can skew its wall clock.

  The flags follow dev-cluster/tmprocs.yml. Every node lists the other nodes as peers by container
  hostname. One node, n1, also has --bootstrap-group: once its peers answer, it creates the group
  from resources/bootstrap.bundle, so no manual /cluster/{group}/init or add-learner step is
  needed. A node that restarts passes the same flags; a node that already holds state for the
  group ignores --bootstrap-group."
  (:require [cheshire.core :as json]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.http :as http]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [jepsen.util :refer [meh]]))

(def dir "/opt/es")
(def binary (str dir "/api"))
(def pidfile (str dir "/api.pid"))
(def logfile (str dir "/api.log"))
(def data-dir (str dir "/data"))
(def bundle-path (str dir "/bootstrap.bundle"))

(def faketime-lib
  "libfaketime, linked by the node image to a path that does not depend on the CPU architecture."
  "/usr/local/lib/libfaketime.so.1")

(def faketime-file
  "The file from which libfaketime reads the api process's clock setting at every call."
  (str dir "/faketime.rc"))

(def faketime-neutral "A faketime setting that leaves the clock alone." "+0 x1")

;; Paths inside the control container, where the Dockerfile puts the built binary and where this
;; project's resources live.
(def local-binary "/opt/es-build/api")
(def local-bundle "/jepsen/resources/bootstrap.bundle")

(def process-name "The process name that pkill matches." "api")

(defn peer-url [node]
  (str (http/base-url node config/port) "/raft"))

(defn raft-url
  "The URL that add-learner records for `node`: its RAFT base mount followed by the group id."
  [node]
  (str (peer-url node) "/" config/group))

(defn scenario-flags
  "Flags that the test options set. Each is left out when its option is nil, so a run without these
  options starts the server with no extra flags. :checkpoint-every-entries and
  :checkpoint-keep-entries make the log compact after a few dozen writes; :ttl-interval makes the
  TTL eviction pass run often enough for a short TTL to expire. :ttl-interval also applies to the
  safety scenario when `--ttl-fraction` is above zero."
  [test]
  (concat
   (when-let [n (:checkpoint-every-entries test)]
     ["--checkpoint-every-entries" (str n)])
   (when-let [n (:checkpoint-keep-entries test)]
     ["--checkpoint-keep-entries" (str n)])
   (when-let [interval (:ttl-interval test)]
     ["--ttl-interval" interval])))

(defn flags
  "The api flags for `node`. A node that is rejoining after a wipe passes `:bootstrap? false`,
  because a fresh n1 that finds its peers running the group refuses to serve it."
  ([test node] (flags test node {}))
  ([test node {:keys [bootstrap?] :or {bootstrap? true}}]
   (let [peers (remove #{node} (:nodes test))]
     (concat
      ["--storage-root" data-dir
       "--http-addr" (str node ":" config/port)
       "--max-bundle-bytes" (str config/max-bundle-bytes)
       "--group" (str config/group ":" (str/join "," (map peer-url peers)))]
      (when (and bootstrap? (= node config/bootstrap-node))
        ["--bootstrap-group" (str config/group "=" bundle-path)])
      (scenario-flags test)))))

(defn cluster-url
  "The URL of /cluster/{group}/`suffix` on `node`."
  [node suffix]
  (str (http/base-url node config/port) "/cluster/" config/group "/" suffix))

(defn metrics
  "This node's /cluster/{group}/metrics as a map, or nil if the node does not answer."
  [node]
  (http/get-json (cluster-url node "metrics") 2000))

(defn log-index
  "The index of a log id as /cluster/{group}/metrics reports it, such as its :snapshot or :purged,
  or nil when the log id is null."
  [log-id]
  (:index log-id))

(defn staged-checkpoint
  "The checkpoint that `node` is receiving, from /cluster/{group}/eviction-cleanup, or nil when it
  has none staged or does not answer."
  [node]
  (:staged_checkpoint (http/get-json (cluster-url node "eviction-cleanup") 1000)))

(defn leader-node
  "The first of `candidates` that reports itself leader, or nil."
  [candidates]
  (->> candidates
       (pmap (fn [node] (when (= "Leader" (:state (metrics node))) node)))
       (remove nil?)
       first))

(defn await-leader!
  "Blocks until `node` reports a leader for the group, or throws after `timeout-ms`."
  [node timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [m (metrics node)]
        (cond
          (some? (:current_leader m)) (info node "sees leader" (:current_leader m))
          (> (System/currentTimeMillis) deadline)
          (throw (ex-info "no leader before the deadline" {:node node :metrics m}))
          :else (do (Thread/sleep 500) (recur)))))))

(defn write-faketime!
  "Sets the wall clock of the api process on the current node to `setting`, a libfaketime string
  such as \"+3600\" or \"+0 x2\". The file is replaced by rename, so the process never reads a
  partial setting."
  [setting]
  (let [tmp (str faketime-file ".tmp")]
    (cu/write-file! (str setting "\n") tmp)
    (c/exec :mv :-f tmp faketime-file)))

(defn start-node!
  ([test node] (start-node! test node {}))
  ([test node flag-opts]
   (apply cu/start-daemon!
          {:logfile logfile :pidfile pidfile :chdir dir
           ;; Only the wall clock is faked: Tokio's timers need the monotonic clock to stay real.
           :env     {:LD_PRELOAD                   faketime-lib
                     :FAKETIME_TIMESTAMP_FILE      faketime-file
                     :FAKETIME_NO_CACHE            "1"
                     :FAKETIME_DONT_FAKE_MONOTONIC "1"}}
          binary
          (flags test node flag-opts))))

(defn signal!
  "Sends `sig` to the api process. pkill exits 1 when no process matched, which is expected for a
  node that is already dead. Any other failure, such as a lost SSH session, is rethrown so that the
  nemesis operation is not reported as done."
  [sig]
  (try (c/exec :pkill sig :-x process-name)
       (catch clojure.lang.ExceptionInfo e
         (when-not (= 1 (:exit (ex-data e))) (throw e)))))

(defn kill-node! []
  (signal! :-9)
  (c/exec :rm :-f pidfile))

(defn post-json
  "POSTs `body` as JSON to /cluster/{group}/`route` on `node`. Returns {:status :body :location}."
  [node route body timeout-ms]
  (http/request :post (cluster-url node route)
                {"content-type" "application/json"}
                (json/generate-string body)
                timeout-ms))

(defn membership-change!
  "Calls the leader's /cluster/{group}/`route` with `body` until it answers 200, and returns the
  response body. The leader is looked up among `candidates` before every attempt, because a
  membership change can move it, and a follower answers 307 or 503. Throws after `timeout-ms`.
  The routes tolerate a repeated request: a voter that is already removed or promoted is skipped,
  and add-learner resumes its wait."
  [candidates route body timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [leader (leader-node candidates)
            result (when leader
                     (try (post-json leader route body 15000)
                          (catch Exception e {:error (str e)})))]
        (cond
          (= 200 (:status result)) (:body result)
          (> (System/currentTimeMillis) deadline)
          (throw (ex-info "membership change did not succeed before the deadline"
                          {:route route :leader leader :result result}))
          :else (do (Thread/sleep 1000) (recur)))))))

(defn await-new-id!
  "Blocks until `node` reports a member id other than `old-id`, and returns it. Throws after
  `timeout-ms`."
  [node old-id timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [id (:id (metrics node))]
        (cond
          (and id (not= id old-id)) id
          (> (System/currentTimeMillis) deadline)
          (throw (ex-info "the restarted node did not report a new member id" {:node node}))
          :else (do (Thread/sleep 500) (recur)))))))

(defn on-node!
  "Runs `f`, a function of no arguments, on `node` over SSH."
  [test node f]
  (c/on-nodes test [node] (fn [_ _] (f))))

(defn others
  "The nodes of `test` other than `node`."
  [test node]
  (remove #{node} (:nodes test)))

(defn wipe-and-rejoin!
  "Wipes `node`'s data and brings it back as a new member of the running group, so that it has to
  install a checkpoint. The order follows dev-cluster/tmprocs.yml. A wiped node gets a new member
  id, and the node answers 421 to its peers' requests for the old id until the membership changes,
  so the steps cannot be reordered. Never call init on a wiped member
  (docs/adr/0007-group-creation-requires-peer-agreement.md).

  1. Read the old member id, then stop the node.
  2. remove-voters on the leader with the old id.
  3. Delete the data directory and start the node, without --bootstrap-group even for n1.
  4. Read the new member id from the node's own metrics.
  5. add-learner, then promote-learners, on the leader.

  `after-kill`, when given, is called with no arguments once step 1 has stopped the node.

  Must run where Jepsen's SSH sessions are available, such as inside a nemesis. Returns
  {:old-id :new-id}."
  [test node & {:keys [after-kill]}]
  (let [peers  (others test node)
        old-id (:id (metrics node))]
    (when-not old-id
      (throw (ex-info "cannot wipe a node that does not report its member id" {:node node})))
    (info node "wiping and rejoining; old member id" old-id)
    (on-node! test node kill-node!)
    (when after-kill (after-kill))
    (let [voters (membership-change! peers "remove-voters" [old-id] 60000)]
      (when (str/includes? voters old-id)
        (throw (ex-info "the old member id is still a voter" {:node node :voters voters}))))
    (on-node! test node #(c/exec :rm :-rf data-dir))
    (on-node! test node #(start-node! test node {:bootstrap? false}))
    (let [new-id (await-new-id! node old-id 60000)]
      (info node "restarted with member id" new-id)
      (membership-change! (:nodes test) "add-learner"
                          {:id new-id :base_url (raft-url node)} 120000)
      (membership-change! (:nodes test) "promote-learners" [new-id] 120000)
      {:old-id old-id :new-id new-id})))

(defn db []
  (reify
    db/DB
    (setup! [_ test node]
      (info node "installing the api binary")
      (c/exec :mkdir :-p dir)
      (c/exec :rm :-rf data-dir logfile)
      (c/upload local-binary binary)
      (c/exec :chmod "+x" binary)
      (c/upload local-bundle bundle-path)
      (write-faketime! faketime-neutral)
      (start-node! test node)
      (await-leader! node 180000))

    (teardown! [_ _test node]
      (info node "tearing down")
      (meh (kill-node!))
      (meh (c/exec :rm :-rf data-dir)))

    db/LogFiles
    (log-files [_ _test _node] [logfile])

    db/Kill
    (start! [_ test node] (start-node! test node) :started)
    (kill! [_ _test _node] (kill-node!) :killed)

    db/Pause
    (pause! [_ _test _node]
      (signal! :-STOP)
      :paused)
    (resume! [_ _test _node]
      (signal! :-CONT)
      :resumed)

    db/Primary
    (primaries [_ test]
      (let [leaders (->> (:nodes test)
                         (pmap (fn [node] (when (= "Leader" (:state (metrics node))) node)))
                         (remove nil?)
                         vec)]
        (when (empty? leaders)
          (info "no node reports itself leader; a fault aimed at the leader will do nothing"))
        leaders))
    (setup-primary! [_ _test _node])))
