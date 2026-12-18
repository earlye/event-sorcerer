(ns event-sorcerer.jepsen.db
  "Installs, starts, kills and pauses the `api` binary on a node. The binary runs under libfaketime,
  so that event-sorcerer.jepsen.clock can skew its wall clock.

  The flags follow dev-cluster/tmprocs.yml. Every node lists the other nodes as peers by container
  hostname. One node, n1, also has --bootstrap-group: once its peers answer, it creates the group
  from resources/bootstrap.bundle, so no manual /cluster/{group}/init or add-learner step is
  needed. A node that restarts passes the same flags; a node that already holds state for the
  group ignores --bootstrap-group."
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

(defn flags [test node]
  (let [peers (remove #{node} (:nodes test))]
    (concat
     ["--storage-root" data-dir
      "--http-addr" (str node ":" config/port)
      "--max-bundle-bytes" (str config/max-bundle-bytes)
      "--group" (str config/group ":" (str/join "," (map peer-url peers)))]
     (when (= node config/bootstrap-node)
       ["--bootstrap-group" (str config/group "=" bundle-path)]))))

(defn metrics
  "This node's /cluster/{group}/metrics as a map, or nil if the node does not answer."
  [node]
  (http/get-json (str (http/base-url node config/port) "/cluster/" config/group "/metrics") 2000))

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
