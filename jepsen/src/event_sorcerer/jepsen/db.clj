(ns event-sorcerer.jepsen.db
  "Installs, starts, kills and pauses the `api` binary on a node.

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

(defn start-node! [test node]
  (apply cu/start-daemon!
         {:logfile logfile :pidfile pidfile :chdir dir}
         binary
         (flags test node)))

(defn kill-node! [_test _node]
  (meh (c/exec :pkill :-9 :-x process-name))
  (meh (c/exec :rm :-f pidfile)))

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
      (start-node! test node)
      (await-leader! node 180000))

    (teardown! [_ _test node]
      (info node "tearing down")
      (kill-node! nil node)
      (meh (c/exec :rm :-rf data-dir)))

    db/LogFiles
    (log-files [_ _test _node] [logfile])

    db/Kill
    (start! [_ test node] (start-node! test node) :started)
    (kill! [_ test node] (kill-node! test node) :killed)

    db/Pause
    (pause! [_ _test _node]
      (c/exec :pkill :-STOP :-x process-name)
      :paused)
    (resume! [_ _test _node]
      (c/exec :pkill :-CONT :-x process-name)
      :resumed)

    db/Primary
    (primaries [_ test]
      (->> (:nodes test)
           (pmap (fn [node] (when (= "Leader" (:state (metrics node))) node)))
           (remove nil?)
           vec))
    (setup-primary! [_ _test _node])))
