(ns event-sorcerer.jepsen.core
  "The test: concurrent appends to a few topics, reads of them during the faults, faults from
  jepsen.nemesis.combined, and the checks in event-sorcerer.jepsen.checker. Run it with
  `just jepsen`."
  (:require [event-sorcerer.jepsen.checker :as es-checker]
            [event-sorcerer.jepsen.client :as es-client]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]
            [jepsen.checker :as checker]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.nemesis.combined :as nc]
            [jepsen.os :as os]
            [jepsen.tests :as tests]))

(defn write-op
  "A fresh write of a unique id to a random topic."
  []
  {:f     :write
   :value {:topic (rand-nth config/topics)
           :id    (str (java.util.UUID/randomUUID))}})

(defn read-op
  "A read of every topic from the client's own node, during the run. It is not :final."
  []
  {:f :read})

(defn es-test
  "Builds the test map from the command-line options."
  [opts]
  (let [db  (es-db/db)
        fault-opts {:db        db
                    :interval  (:nemesis-interval opts)
                    :faults    #{:partition :kill :pause}
                    ;; Partition the leader, one node or a majority. Aiming only at the leader
                    ;; does nothing while a kill or pause has left no reachable leader. Kill and
                    ;; pause either a random node or the leader.
                    :partition {:targets [:primaries :one :majority]}
                    :kill      {:targets [:one :primaries]}
                    :pause     {:targets [:one :primaries]}}
        ;; Not nc/nemesis-package: it always composes the file-corruption nemesis, whose setup
        ;; downloads an x86_64 bitflip binary onto every node even when that fault is disabled.
        pkg (nc/compose-packages [(nc/partition-package fault-opts)
                                  (nc/db-package fault-opts)])]
    (merge tests/noop-test
           opts
           {:name      "event-sorcerer"
            :os        os/noop
            :db        db
            :client    (es-client/client)
            :nemesis   (:nemesis pkg)
            :plot      {:nemeses (:perf pkg)}
            :checker   (checker/compose
                        {:event-sorcerer (es-checker/checker config/topics)
                         :perf           (checker/perf)
                         :exceptions     (checker/unhandled-exceptions)})
            :generator (gen/phases
                        (->> (gen/any (gen/stagger (/ 1 (:rate opts)) write-op)
                                      (gen/stagger (/ 4 (:rate opts)) read-op))
                             (gen/nemesis (:generator pkg))
                             (gen/time-limit (:time-limit opts)))
                        (gen/log "Healing every fault")
                        (gen/nemesis (:final-generator pkg))
                        (gen/log "Waiting for the cluster to settle")
                        (gen/sleep (:settle-time opts))
                        (gen/log "Reading every topic from every node")
                        (gen/clients (gen/each-thread (gen/once {:f :read :final true}))))})))

(def cli-opts
  [[nil "--nemesis-interval SECONDS" "Mean seconds between fault operations."
    :default 8
    :parse-fn #(Double/parseDouble %)
    :validate [pos? "must be positive"]]
   [nil "--rate HZ" "Approximate total writes per second. Reads run at a quarter of this rate."
    :default 20
    :parse-fn #(Double/parseDouble %)
    :validate [pos? "must be positive"]]
   [nil "--settle-time SECONDS" "Seconds to wait after the last heal before the final reads."
    :default 20
    :parse-fn #(Long/parseLong %)
    :validate [#(>= % 0) "must not be negative"]]
   [nil "--max-unacknowledged-share SHARE"
    (str "Largest share of writes that may fail or be indeterminate before the result is UNKNOWN."
         " From 0 to 1; 1 turns the check off.")
    :default es-checker/default-max-unacknowledged-share
    :parse-fn #(Double/parseDouble %)
    :validate [#(<= 0 % 1) "must be between 0 and 1"]]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn  es-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
