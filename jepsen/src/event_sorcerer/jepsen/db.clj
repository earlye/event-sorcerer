(ns event-sorcerer.jepsen.db
  "Installs, starts, kills and pauses the `api` binary on a node. The binary runs under libfaketime,
  so that event-sorcerer.jepsen.clock can skew its wall clock.

  The flags follow dev-cluster/tmprocs.yml. Every node lists the other nodes as peers by container
  hostname. One node, n1, also has --bootstrap-group: once its peers answer, it creates the group
  from resources/bootstrap.bundle, so no manual /cluster/{group}/init or add-learner step is
  needed. A node that restarts passes the same flags; a node that already holds state for the
  group ignores --bootstrap-group.

  The flags come from an atom in the test, :node-flags, so that the membership nemesis can change
  a node's peers or drop --bootstrap-group before it restarts the node. In membership mode the
  spare nodes are in no other node's peer list; each spare lists the voters as its peers and has
  no --bootstrap-group."
  (:require [clojure.string :as str]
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

(defn scenario-flags
  "Flags that the test options set. Each is left out when its option is nil, so a run without these
  options starts the server with no extra flags. :checkpoint-every-entries and
  :checkpoint-keep-entries make the log compact after a few dozen writes; :ttl-interval makes the
  TTL eviction pass run often enough for a short TTL to expire. :ttl-interval also applies to the
  safety scenario when `--ttl-fraction` is above zero. :evict-interval and :evict-chunk-events set
  how often the chain-purge loop runs and how many events one chunk may delete."
  [test]
  (concat
   (when-let [n (:checkpoint-every-entries test)]
     ["--checkpoint-every-entries" (str n)])
   (when-let [n (:checkpoint-keep-entries test)]
     ["--checkpoint-keep-entries" (str n)])
   (when-let [interval (:ttl-interval test)]
     ["--ttl-interval" interval])
   (when-let [interval (:evict-interval test)]
     ["--evict-interval" interval])
   (when-let [n (:evict-chunk-events test)]
     ["--evict-chunk-events" (str n)])))

(defn cluster-url
  "The URL of /cluster/{group}/`suffix` on `node`."
  [node suffix]
  (str (http/base-url node config/port) "/cluster/" config/group "/" suffix))

(defn initial-flags
  "The starting flags of every node, as a map of node to {:bootstrap? :peers :hold?}. Every node
  lists the voters other than itself as peers, so a spare, which is not a voter, lists them all.
  Only the bootstrap node creates the group. :hold? is true while a nemesis keeps the node
  stopped on purpose: `start!` then leaves it down."
  [nodes voters]
  (into {} (for [n nodes]
             [n {:bootstrap? (= n config/bootstrap-node)
                 :peers      (vec (remove #{n} voters))
                 :hold?      false}])))

(defn node-flags
  "The current flag state of `node`: from the test's :node-flags atom, or the initial state when
  the test has none."
  [test node]
  (or (some-> (:node-flags test) deref (get node))
      (get (initial-flags (:nodes test) (:nodes test)) node)))

(defn update-flags!
  "Applies `f` and `args` to the flag state of `node`, in the test's :node-flags atom."
  [test node f & args]
  (apply swap! (:node-flags test) update node f args))

(defn flags
  "The api flags for `node`: the node's entry in :node-flags, then the scenario flags."
  [test node]
  (let [{:keys [bootstrap? peers]} (node-flags test node)]
    (concat
     ["--storage-root" data-dir
      "--http-addr" (str node ":" config/port)
      "--max-bundle-bytes" (str config/max-bundle-bytes)
      "--group" (str config/group ":" (str/join "," (map peer-url peers)))]
     (when bootstrap?
       ["--bootstrap-group" (str config/group "=" bundle-path)])
     (scenario-flags test))))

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

(defn eviction-cleanup
  "This node's /cluster/{group}/eviction-cleanup as a map with the server's keys (:purged_through,
  :compact_through, :staged_checkpoint, :staging_stale, :cleanup_enabled), or nil when the node
  does not answer."
  [node]
  (http/get-json (cluster-url node "eviction-cleanup") 2000))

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

(defn await-id!
  "Blocks until `node` answers its metrics, and returns its member id. Throws after `timeout-ms`."
  [node timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [m (metrics node)]
        (cond
          (some? (:id m)) (:id m)
          (> (System/currentTimeMillis) deadline)
          (throw (ex-info "no metrics before the deadline" {:node node}))
          :else (do (Thread/sleep 500) (recur)))))))

(defn write-faketime!
  "Sets the wall clock of the api process on the current node to `setting`, a libfaketime string
  such as \"+3600\" or \"+0 x2\". The file is replaced by rename, so the process never reads a
  partial setting."
  [setting]
  (let [tmp (str faketime-file ".tmp")]
    (cu/write-file! (str setting "\n") tmp)
    (c/exec :mv :-f tmp faketime-file)))

(defn start-node! [test node]
  (apply cu/start-daemon!
         {:logfile logfile :pidfile pidfile :chdir dir
          ;; Only the wall clock is faked: Tokio's timers need the monotonic clock to stay real.
          :env     {:LD_PRELOAD                   faketime-lib
                    :FAKETIME_TIMESTAMP_FILE      faketime-file
                    :FAKETIME_NO_CACHE            "1"
                    :FAKETIME_DONT_FAKE_MONOTONIC "1"}}
         binary
         (flags test node)))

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

(defn on-node!
  "Runs `f`, a function of no arguments, on `node` over SSH."
  [test node f]
  (c/on-nodes test [node] (fn [_ _] (f))))

(defn others
  "The nodes of `test` other than `node`."
  [test node]
  (remove #{node} (:nodes test)))

(defn wipe-data!
  "Deletes the node's storage. Stop the node first."
  []
  (c/exec :rm :-rf data-dir))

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
      ;; A spare has no group to lead until add-learner brings it in, so it only has to answer.
      (if (contains? (set (:spares test)) node)
        (await-id! node 180000)
        (await-leader! node 180000)))

    (teardown! [_ _test node]
      (info node "tearing down")
      (meh (kill-node!))
      (meh (c/exec :rm :-rf data-dir)))

    db/LogFiles
    (log-files [_ _test _node] [logfile])

    db/Kill
    (start! [_ test node]
      (if (:hold? (node-flags test node))
        :held
        (do (start-node! test node) :started)))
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
