(ns event-sorcerer.jepsen.core
  "The test: concurrent appends to a few topics and projection upserts that mix required and
  bypassed consensus, faults, and the checks in event-sorcerer.jepsen.checker. Run it with
  `just jepsen`.

  Clients also read every topic during the run. The default scenario, safety, uses the faults of jepsen.nemesis.combined and
  event-sorcerer.jepsen.clock and event-sorcerer.jepsen.nemesis. With --membership it also changes
  the cluster membership while the faults run, and checks the metrics
  (event-sorcerer.jepsen.membership-checker). The checkpoint scenarios (see
  event-sorcerer.jepsen.catch-up) replace the faults and add checks; they do not combine with
  --membership. So does the chain-purge scenario (event-sorcerer.jepsen.purge), which requests
  chain purges with events.evict_immediately and faults the cluster while they run."
  (:require [clojure.string :as str]
            [event-sorcerer.jepsen.catch-up :as catch-up]
            [event-sorcerer.jepsen.checker :as es-checker]
            [event-sorcerer.jepsen.client :as es-client]
            [event-sorcerer.jepsen.clock :as es-clock]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]
            [event-sorcerer.jepsen.membership-checker :as es-membership-checker]
            [event-sorcerer.jepsen.membership-nemesis :as es-membership-nemesis]
            [event-sorcerer.jepsen.nemesis :as es-nemesis]
            [event-sorcerer.jepsen.purge :as purge]
            [event-sorcerer.jepsen.purge-checker :as es-purge-checker]
            [jepsen.checker :as checker]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.nemesis.combined :as nc]
            [jepsen.net :as net]
            [jepsen.os :as os]
            [jepsen.tests :as tests]))

(def scenarios
  "The values of --scenario."
  #{"safety" "checkpoint-lag" "checkpoint-wipe" "chain-purge"})

(defn purge-scenario?
  "Does this scenario purge chains with events.evict_immediately?"
  [scenario]
  (= "chain-purge" scenario))

(defn checkpoint-scenario?
  "Does this scenario make a node install a checkpoint?"
  [scenario]
  (contains? #{"checkpoint-lag" "checkpoint-wipe"} scenario))

(def default-faults #{:partition :kill :pause :clock})

(def known-faults (into default-faults es-nemesis/shapes))

(defn parse-faults
  "A set of faults from a comma-separated string such as \"partition,kill,bridge\"."
  [s]
  (into #{} (comp (map str/trim) (remove str/blank?) (map keyword)) (str/split s #",")))

(def large-fraction "The share of writes that are large, when --large-payloads is on." 0.05)

(defn write-op
  "A fresh write of a unique id to a random topic. With probability :ttl-fraction the write asks
  for a TTL of :ttl-seconds seconds. With :large-payloads, some writes carry one of
  config/large-sizes as their :size."
  ([] (write-op {}))
  ([{:keys [ttl-fraction ttl-seconds large-payloads]}]
   (let [ttl?  (and ttl-fraction (< (rand) ttl-fraction))
         size  (when (and large-payloads (< (rand) large-fraction))
                 (rand-nth config/large-sizes))]
     {:f     :write
      :value (cond-> {:topic (rand-nth config/topics)
                      :id    (str (java.util.UUID/randomUUID))}
               ttl? (assoc :ttl (str "PT" ttl-seconds "S"))
               size (assoc :size size))})))

(defn read-op
  "A read of every topic from the client's own node, during the run. It is not :final."
  []
  {:f :read})

(defn row-op
  "A fresh upsert of a unique id into the projection type, by a randomly chosen write mode."
  []
  {:f     :write-row
   :value {:topic config/projection
           :id    (str (java.util.UUID/randomUUID))
           :mode  (rand-nth [:required :bypass])}})

(defn client-generator
  "What the clients do: operations at about :rate per second, mostly writes of topic events and
  projection rows, plus a plain read of every topic about a quarter as often as a write. When
  :peek? is set, which the checkpoint scenarios do, one operation in seven of the writes-and-rows
  mix is a :peek (a quick read of the topics from the node that is catching up), one is a
  :positions (a quick read of the consumer positions from that node), and one is an :ack of a
  random acknowledged write. In membership mode, one more thread polls the metrics of every node
  about once a second."
  [{:keys [rate peek? membership] :as opts}]
  (let [write            (fn [] (write-op opts))
        ops              (gen/stagger (/ 1 rate)
                                      (if peek?
                                        (gen/mix [write write row-op row-op
                                                  (fn [] {:f :peek})
                                                  (fn [] {:f :ack})
                                                  (fn [] {:f :positions})])
                                        (gen/mix [write row-op])))
        writes-and-reads (gen/any ops (gen/stagger (/ 4 rate) read-op))]
    (if membership
      (gen/reserve 1 (gen/stagger 1 (gen/repeat {:f :metrics})) writes-and-reads)
      writes-and-reads)))

(defn safety-faults
  "The default faults: the partitions, kills, pauses and other shapes that --faults selects, and
  with `membership?` the membership nemesis. Returns the :nemesis, :generator, :final-generator
  and :plot parts of the test, and in membership mode the :probe-generator."
  [opts db membership?]
  (let [fault-opts {:db        db
                    :interval  (:nemesis-interval opts)
                    :faults    (:faults opts)
                    ;; Partition the leader, one node or a majority. Aiming only at the leader
                    ;; does nothing while a kill or pause has left no reachable leader. Kill and
                    ;; pause either a random node or the leader.
                    :partition {:targets [:primaries :one :majority]}
                    :kill      {:targets [:one :primaries]}
                    :pause     {:targets [:one :primaries]}}
        ;; Not nc/nemesis-package: it always composes the file-corruption nemesis, whose setup
        ;; downloads an x86_64 bitflip binary onto every node even when that fault is disabled.
        pkg (nc/compose-packages
             (cond-> [(nc/partition-package fault-opts)
                      (nc/db-package fault-opts)
                      (es-clock/clock-package fault-opts)
                      (es-nemesis/package fault-opts)]
               membership? (conj (es-membership-nemesis/package fault-opts))))]
    (cond-> {:nemesis         (:nemesis pkg)
             :generator       (:generator pkg)
             :final-generator (:final-generator pkg)
             :plot            {:nemeses (:perf pkg)}}
      membership? (assoc :probe-generator es-membership-nemesis/probe-generator))))

(defn checkpoint-faults
  "The faults of a checkpoint scenario. `opts` must already hold the checkpoint settings. The
  --faults option does not apply."
  [opts]
  {:nemesis         (catch-up/catch-up-nemesis opts)
   :generator       (if (= "checkpoint-wipe" (:scenario opts))
                      (catch-up/wipe-generator opts)
                      (catch-up/lag-generator opts))
   :final-generator (catch-up/final-generator)})

(defn purge-faults
  "The faults of the chain-purge scenario: one purge cycle per fault of --faults that it supports
  (see event-sorcerer.jepsen.purge/cycle-faults), repeated until the time limit."
  [opts]
  {:nemesis         (purge/nemesis opts)
   :generator       (purge/generator opts)
   :final-generator (purge/final-generator)})

(defn with-scenario-defaults
  "Fills in what the scenario and the TTL option need: small checkpoint settings, a quick TTL pass
  on the server, and mid-run reads. The chain-purge scenario gets a quick purge loop and small purge
  chunks, so that a chain takes several chunks. The default scenario with no TTL option is returned
  unchanged apart from :ttl-fraction."
  [opts]
  (let [checkpoint? (checkpoint-scenario? (:scenario opts))
        fraction    (or (:ttl-fraction opts) (if checkpoint? 0.1 0))]
    (cond-> (assoc opts :ttl-fraction fraction)
      checkpoint?   (assoc :checkpoint-every-entries (or (:checkpoint-every-entries opts) 50)
                           :checkpoint-keep-entries (or (:checkpoint-keep-entries opts) 0)
                           :peek? true)
      (purge-scenario? (:scenario opts))
      (assoc :evict-interval (or (:evict-interval opts) "PT0.5S")
             :evict-chunk-events (or (:evict-chunk-events opts) 4))
      (pos? fraction) (assoc :ttl-interval "PT1S"))))

(defn es-test
  "Builds the test map from the command-line options. The nodes are n1 to n`node-count`; any
  --node options are ignored. With --membership, n1 to n3 are the voters and the other nodes are
  spares. --membership cannot be combined with a checkpoint scenario or the chain-purge scenario."
  [opts]
  (reset! config/ack-targets [])
  (let [opts        (with-scenario-defaults opts)
        checkpoint? (checkpoint-scenario? (:scenario opts))
        purge?      (purge-scenario? (:scenario opts))
        membership? (boolean (:membership opts))]
    (when (and membership? (or checkpoint? purge?))
      (throw (ex-info "--membership cannot be combined with a checkpoint scenario or chain-purge"
                      {:scenario (:scenario opts)})))
    (when (and purge? (= [:none] (purge/cycle-faults (:faults opts))))
      (throw (ex-info (str "chain-purge needs at least one of the faults kill, pause and partition "
                           "in --faults; the others do not apply to it")
                      {:faults (:faults opts)})))
    (when (and membership? (not= config/membership-node-count (:node-count opts)))
      (throw (ex-info (str "--membership needs --node-count " config/membership-node-count
                           ": three voters and two spares")
                      {:node-count (:node-count opts)})))
    (let [db     (es-db/db)
          nodes  (config/node-names (:node-count opts))
          voters (if membership? (vec (take config/membership-voter-count nodes)) nodes)
          faults (cond
                   checkpoint? (checkpoint-faults opts)
                   purge?      (purge-faults opts)
                   :else       (safety-faults opts db membership?))]
      (merge tests/noop-test
             opts
             (select-keys faults [:plot])
             {:name        (if (or checkpoint? purge?)
                             (str "event-sorcerer-" (:scenario opts))
                             "event-sorcerer")
              :chain-purge? purge?
              :nodes       nodes
              :membership? membership?
              :voters      voters
              :spares      (vec (remove (set voters) nodes))
              :node-flags  (atom (es-db/initial-flags nodes voters))
              :os          os/noop
              ;; Partitions, including the learner probe, call net/drop-all! on this.
              :net         net/iptables
              :db          db
              :client      (es-client/client)
              :nemesis     (:nemesis faults)
              :checker     (checker/compose
                            (cond-> {:event-sorcerer (es-checker/checker
                                                      config/topics
                                                      (:large-payloads opts)
                                                      {:require-checkpoint? checkpoint?})
                                     :mixed-consensus (es-checker/mixed-checker config/projection)
                                     :progress       (es-checker/progress-checker)
                                     :perf           (checker/perf)
                                     :exceptions     (checker/unhandled-exceptions)}
                              membership? (assoc :membership (es-membership-checker/checker))
                              purge?      (assoc :chain-purge
                                                     (es-purge-checker/checker
                                                      (purge/cycle-faults (:faults opts))))))
              :generator   (apply gen/phases
                                  (concat
                                   [(->> (client-generator opts)
                                         (gen/nemesis (:generator faults))
                                         (gen/time-limit (:time-limit opts)))
                                    (gen/log "Healing every fault")
                                    (gen/nemesis (:final-generator faults))]
                                   (when membership?
                                     [(gen/log "Probing learners with no other fault running")
                                      (gen/nemesis (:probe-generator faults))])
                                   [(gen/log "Waiting for the cluster to settle")
                                    (gen/sleep (:settle-time opts))]
                                   (when membership?
                                     [(gen/log "Polling the metrics of every node")
                                      (gen/clients (gen/each-thread (gen/once {:f :metrics})))])
                                   [(gen/log "Reading every topic from every node")
                                    (gen/clients (gen/each-thread (gen/once {:f :read :final true})))]
                                   (when checkpoint?
                                     [(gen/log "Reading the acks and consumer positions")
                                      (gen/clients (gen/each-thread
                                                    (gen/once {:f :positions
                                                               :value {:final? true}})))
                                      (gen/log "Reading the checkpoint and purge indexes")
                                      (gen/clients (gen/each-thread (gen/once {:f :metrics})))])
                                   (when purge?
                                     [(gen/log "Waiting for every node to clean up its copies")
                                      (gen/clients (gen/each-thread (gen/once {:f :cleanup})))])))}))))

(def fault-names (str/join ", " (map name (sort known-faults))))

(def cli-opts
  [[nil "--node-count N" "Number of nodes, 3 or 5. The nodes are n1 to nN."
    :default config/default-node-count
    :parse-fn #(Long/parseLong %)
    :validate [config/node-counts "must be 3 or 5"]]
   [nil "--membership"
    (str "Change the membership while the faults run, and check the metrics. Needs --node-count "
         config/membership-node-count ": n1 to n3 are voters and n4 and n5 are spares. Only "
         "with --scenario safety.")
    :default false]
   [nil "--faults FAULTS" (str "Comma-separated faults. Any of: " fault-names ". "
                               "The checkpoint scenarios ignore this option, and chain-purge uses "
                               "only kill, pause and partition, aimed at the leader, except that "
                               "lag-follower pauses a follower and restart-all kills every node.")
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
    :validate [#(<= 0 % 1) "must be between 0 and 1"]]
   [nil "--scenario NAME"
    (str "The faults and checks to run: safety (random partitions, kills and pauses), "
         "checkpoint-lag (a follower falls behind the compacted log, then the transfer is "
         "interrupted), checkpoint-wipe (a node is wiped and rejoins) or chain-purge (chains are "
         "purged with events.evict_immediately while faults run). "
         "The checkpoint scenarios need --time-limit of at least 60, chain-purge at least 120.")
    :default "safety"
    :validate [scenarios (str "must be one of " (pr-str (sort scenarios)))]]
   [nil "--lag-fault FAULT" "checkpoint-lag: how to keep the follower away: pause or partition."
    :default :pause
    :parse-fn keyword
    :validate [#{:pause :partition} "must be pause or partition"]]
   [nil "--interrupt HOW"
    "checkpoint-lag: how to interrupt the transfer: kill-leader, partition or none."
    :default :kill-leader
    :parse-fn keyword
    :validate [#{:kill-leader :partition :none} "must be kill-leader, partition or none"]]
   [nil "--checkpoint-every-entries N"
    "The server's --checkpoint-every-entries. The checkpoint scenarios default to 50."
    :parse-fn #(Long/parseLong %)
    :validate [pos? "must be positive"]]
   [nil "--checkpoint-keep-entries N"
    "The server's --checkpoint-keep-entries. The checkpoint scenarios default to 0."
    :parse-fn #(Long/parseLong %)
    :validate [#(>= % 0) "must not be negative"]]
   [nil "--ttl-fraction FRACTION"
    (str "The fraction of writes, from 0 to 1, that carry a short TTL. The checkpoint scenarios "
         "default to 0.1, the others to 0. The servers then run a TTL pass every second.")
    :parse-fn #(Double/parseDouble %)
    :validate [#(<= 0 % 1) "must be between 0 and 1"]]
   [nil "--ttl-seconds SECONDS"
    (str "The TTL of those writes. Keep it above the client's 15 second write deadline, so that "
         "a retried write cannot outlive its own TTL.")
    :default 20
    :parse-fn #(Long/parseLong %)
    :validate [pos? "must be positive"]]
   [nil "--evict-interval DURATION"
    (str "The server's --evict-interval, an ISO 8601 duration such as PT0.5S. chain-purge "
         "defaults to PT0.5S; the other scenarios leave the server's default of PT1S.")
    :validate [#(re-matches #"PT.+" %) "must be an ISO 8601 duration such as PT0.5S"]]
   [nil "--evict-chunk-events N"
    "The server's --evict-chunk-events. chain-purge defaults to 4, so that a chain takes several chunks."
    :parse-fn #(Long/parseLong %)
    :validate [pos? "must be positive"]]
   [nil "--chain-length N"
    "chain-purge: members written under each chain's root, not counting the root or the decoys."
    :default purge/default-chain-length
    :parse-fn #(Long/parseLong %)
    :validate [pos? "must be positive"]]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn  es-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
