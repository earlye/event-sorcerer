(ns event-sorcerer.jepsen.core
  "The test: concurrent appends to a few topics and projection upserts that mix required and
  bypassed consensus, faults from jepsen.nemesis.combined and event-sorcerer.jepsen.clock and
  event-sorcerer.jepsen.nemesis, and the checks in event-sorcerer.jepsen.checker. Run it with
  `just jepsen`."
  (:require [clojure.string :as str]
            [event-sorcerer.jepsen.checker :as es-checker]
            [event-sorcerer.jepsen.client :as es-client]
            [event-sorcerer.jepsen.clock :as es-clock]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]
            [event-sorcerer.jepsen.nemesis :as es-nemesis]
            [jepsen.checker :as checker]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.nemesis.combined :as nc]
            [jepsen.os :as os]
            [jepsen.tests :as tests]))

(def default-faults #{:partition :kill :pause :clock})

(def known-faults (into default-faults es-nemesis/shapes))

(defn parse-faults
  "A set of faults from a comma-separated string such as \"partition,kill,bridge\"."
  [s]
  (into #{} (comp (map str/trim) (remove str/blank?) (map keyword)) (str/split s #",")))

(def large-fraction "The share of writes that are large, when --large-payloads is on." 0.05)

(defn write-op
  "A generator function. Each call makes a fresh write of a unique id to a random topic. With
  `large-payloads?`, some writes carry one of config/large-sizes as their :size."
  [large-payloads?]
  (fn []
    (let [size (when (and large-payloads? (< (rand) large-fraction))
                 (rand-nth config/large-sizes))]
      {:f     :write
       :value (cond-> {:topic (rand-nth config/topics)
                       :id    (str (java.util.UUID/randomUUID))}
                size (assoc :size size))})))

(defn row-op
  "A fresh upsert of a unique id into the projection type, by a randomly chosen write mode."
  []
  {:f     :write-row
   :value {:topic config/projection
           :id    (str (java.util.UUID/randomUUID))
           :mode  (rand-nth [:required :bypass])}})

(defn es-test
  "Builds the test map from the command-line options. The nodes are n1 to n`node-count`; any
  --node options are ignored."
  [opts]
  (let [db  (es-db/db)
        faults (:faults opts)
        fault-opts {:db        db
                    :interval  (:nemesis-interval opts)
                    :faults    faults
                    ;; Partition the leader, one node or a majority. Aiming only at the leader
                    ;; does nothing while a kill or pause has left no reachable leader. Kill and
                    ;; pause either a random node or the leader.
                    :partition {:targets [:primaries :one :majority]}
                    :kill      {:targets [:one :primaries]}
                    :pause     {:targets [:one :primaries]}}
        ;; Not nc/nemesis-package: it always composes the file-corruption nemesis, whose setup
        ;; downloads an x86_64 bitflip binary onto every node even when that fault is disabled.
        pkg (nc/compose-packages [(nc/partition-package fault-opts)
                                  (nc/db-package fault-opts)
                                  (es-clock/clock-package fault-opts)
                                  (es-nemesis/package fault-opts)])]
    (merge tests/noop-test
           opts
           {:name      "event-sorcerer"
            :nodes     (config/node-names (:node-count opts))
            :os        os/noop
            :db        db
            :client    (es-client/client)
            :nemesis   (:nemesis pkg)
            :plot      {:nemeses (:perf pkg)}
            :checker   (checker/compose
                        {:event-sorcerer  (es-checker/checker config/topics (:large-payloads opts))
                         :mixed-consensus (es-checker/mixed-checker config/projection)
                         :progress        (es-checker/progress-checker)
                         :perf            (checker/perf)
                         :exceptions      (checker/unhandled-exceptions)})
            :generator (gen/phases
                        (->> (gen/stagger (/ 1 (:rate opts))
                                          (gen/mix [(write-op (:large-payloads opts)) row-op]))
                             (gen/nemesis (:generator pkg))
                             (gen/time-limit (:time-limit opts)))
                        (gen/log "Healing every fault")
                        (gen/nemesis (:final-generator pkg))
                        (gen/log "Waiting for the cluster to settle")
                        (gen/sleep (:settle-time opts))
                        (gen/log "Reading every topic from every node")
                        (gen/clients (gen/each-thread (gen/once {:f :read}))))})))

(def fault-names (str/join ", " (map name (sort known-faults))))

(def cli-opts
  [[nil "--node-count N" "Number of nodes, 3 or 5. The nodes are n1 to nN."
    :default config/default-node-count
    :parse-fn #(Long/parseLong %)
    :validate [config/node-counts "must be 3 or 5"]]
   [nil "--faults FAULTS" (str "Comma-separated faults. Any of: " fault-names ".")
    :default default-faults
    :parse-fn parse-faults
    :validate [#(and (seq %) (every? known-faults %)) (str "must be a list from: " fault-names)]]
   [nil "--large-payloads"
    (str "Mix in writes just under the " config/max-bundle-bytes
         "-byte --max-bundle-bytes limit, at 600 KiB, and over the limit.")]
   [nil "--nemesis-interval SECONDS" "Mean seconds between fault operations."
    :default 8
    :parse-fn #(Double/parseDouble %)
    :validate [pos? "must be positive"]]
   [nil "--rate HZ" "Approximate total writes per second."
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
