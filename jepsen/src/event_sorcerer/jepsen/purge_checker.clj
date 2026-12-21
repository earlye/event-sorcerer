(ns event-sorcerer.jepsen.purge-checker
  "The checks of the chain-purge scenario (see event-sorcerer.jepsen.purge), applied to the cycles
  that the nemesis recorded, the final reads of every node, and the eviction-cleanup state that
  every node reported after the last heal.

  1. Purged data is gone on every node. Every acknowledged member of a chain whose purge request
     was acknowledged, or whose completion a node lists, is absent from that node's chain topic.
     An acknowledged request must complete, so a member that is still there after the final heal
     and settle time is a failure, whether the purge never ran or a node brought the member back.
  2. Every acknowledged request has an events.evict_completed on every node, with the same
     `deleted` on each, and at least as large as the number of acknowledged members. Every
     acknowledged member was stored before the request, and each links to a stored member, so the
     walk reaches every one of them.
  3. No acknowledged decoy is lost. A decoy is an event in the chain topic that no purge reaches:
     one with no links, one that links to the root under another key, and one that links to the
     first decoy under the chain's own key. The ordinary writes of the run, which share the
     cluster with the purges, are checked by the checker for the safety scenario.
  4. The chain topic holds no id twice, no id that the nemesis did not write, and reads as the same
     sequence on every node.
  5. Residual copies are cleaned up (ADR 0008, \"Residual copies\"). Every node reports, from
     GET /cluster/{group}/eviction-cleanup, that its cleanup loop is on, that it holds no staged
     checkpoint and no stale staging, and that it has purged its log through the highest
     `compact_through` that any node reports: the log index of the latest purge completion. ADR
     0008 names the leader's `compact_through`, read once the completion appears in es.evict, as
     the target, and says that a member's own value is only a record of what it has seen. A node
     that lags reports an older one. The checker has no way to tell which node is the leader at
     the end, so it uses the highest value across nodes as a stand-in. The endpoint cannot show
     that the log has no copy of an evicted event, only that the log is purged through the entry
     that completed the purge, which is what the server promises.

  What is not checked: a member whose write was not acknowledged, and a request that was
  indeterminate, may or may not be purged, so nothing is asked of them. A purge does not remove
  free pages in the database file (ADR 0008), and Jepsen cannot look at them.

  The result is :unknown, not valid, when some node has no final read or no cleanup state, when no
  purge request was acknowledged, when no node reports a `compact_through`, when any cycle
  recorded an :error or a :heal-error, or when a fault that the run was to exercise has no acknowledged cycle in
  which it took effect. A :lag-follower cycle took effect only if the other nodes completed the
  purge while the follower was away, and a :restart-all cycle only if it restarted the nodes.
  Without that last rule, a run in which every fault failed to start would be valid."
  (:require [clojure.set :as set]
            [event-sorcerer.jepsen.checker :as es-checker]
            [event-sorcerer.jepsen.config :as config]
            [jepsen.checker :as checker]))

(defn cycles
  "The :value of every completed :purge-cycle operation that got as far as writing a chain."
  [history]
  (->> history
       (filter #(and (= :nemesis (:process %))
                     (= :purge-cycle (:f %))
                     (map? (:value %))
                     (:chain (:value %))))
       (mapv :value)))

(defn- all-cycles
  "The :value of every completed :purge-cycle operation, including one that failed before it wrote
  a chain."
  [history]
  (->> history
       (filter #(and (= :nemesis (:process %))
                     (= :purge-cycle (:f %))
                     (map? (:value %))))
       (mapv :value)))

(defn- acked-request? [c] (= :acked (get-in c [:request :outcome])))

(defn- request-id [c] (get-in c [:request :id]))

(defn- members [c] (set (get-in c [:chain :members-acked])))

(defn- latest-by-node
  "The :value of the last successful operation of kind `f` for each node."
  [f history]
  (->> history
       (filter #(and (= f (:f %)) (= :ok (:type %))))
       (reduce (fn [m op] (assoc m (:node (:value op)) (:value op))) {})))

(defn- check-node
  "The problems with one node's final read, as a map of problem to the ids or requests concerned.
  A problem with nothing to report is left out. `cs` is the cycles."
  [cs node-read]
  (let [ids         (get-in node-read [:topics config/chain-topic] [])
        present     (set ids)
        completions (:evict-completions node-read)
        attempted   (into #{} (mapcat #(get-in % [:chain :attempted])) cs)
        purged      (filter #(or (acked-request? %) (contains? completions (request-id %))) cs)
        decoys      (into #{} (mapcat #(get-in % [:chain :decoys-acked])) cs)]
    (into {}
          (remove (comp empty? val))
          {:purged-data-still-present
           (es-checker/limited
            (sort (set/intersection present (into #{} (mapcat members) purged))))

           :decoys-lost
           (es-checker/limited (sort (set/difference decoys present)))

           :duplicated
           (es-checker/duplicates ids)

           :unexpected
           (es-checker/limited (remove attempted ids))

           :no-completion
           (es-checker/limited
            (for [c cs
                  :when (and (acked-request? c)
                             (not (contains? completions (request-id c))))]
              (request-id c)))

           :completion-undercounts
           (es-checker/limited
            (for [c cs
                  :when (acked-request? c)
                  :let [deleted (get completions (request-id c))]
                  :when (and deleted (< deleted (count (members c))))]
              {:request              (request-id c)
               :deleted              deleted
               :acknowledged-members (count (members c))}))})))

(defn- completion-disagreements
  "The acknowledged requests whose completion reports different `deleted` totals on different nodes,
  as a map of request to node to total."
  [cs reads]
  (into {}
        (for [c cs
              :when (acked-request? c)
              :let [totals (into {} (for [[n r] reads
                                          :let [d (get (:evict-completions r) (request-id c))]
                                          :when d]
                                      [n d]))]
              :when (> (count (set (vals totals))) 1)]
          [(request-id c) totals])))

(defn- cleanup-problems
  "The problems in the eviction-cleanup state of each node, as a map of node to problems, given the
  state of every node and `target`, the highest compact_through that any of them reports."
  [cleanups target]
  (into {}
        (for [[node s] cleanups
              :let [problems (cond-> {}
                               (not (:cleanup-enabled? s))
                               (assoc :cleanup-disabled true)

                               (some? (:staged-checkpoint s))
                               (assoc :staged-checkpoint (:staged-checkpoint s))

                               (:staging-stale? s)
                               (assoc :staging-stale true)

                               (and (some? target)
                                    (or (nil? (:purged-through s)) (< (:purged-through s) target)))
                               (assoc :purged-through-behind
                                      {:purged-through (:purged-through s) :target target}))]
              :when (seq problems)]
          [node problems])))

(defn- took-effect?
  "Did the fault of cycle `c` take effect, as far as the record shows? The cycle must have had an
  acknowledged request and no error, and for :lag-follower and :restart-all it must have the flag
  that says that the fault did its work."
  [c]
  (and (acked-request? c)
       (not (:error c))
       (case (:fault c)
         :lag-follower (true? (:completed-while-lagging? c))
         :restart-all  (true? (:restarted-all? c))
         true)))

(defn check-purge
  "`nodes` are the expected nodes and `history` the test's history. `faults` is the vector of faults
  that the run was to exercise (see event-sorcerer.jepsen.purge/cycle-faults). The result is
  :unknown when one of them never took effect. Without `faults`, that is not checked. Returns the
  result map."
  ([nodes history] (check-purge nodes history nil))
  ([nodes history faults]
    (let [cs            (cycles history)
          errors        (filter (some-fn :error :heal-error) (all-cycles history))
          acked-cycles  (filter acked-request? cs)
          not-exercised (vec (remove (set (map :fault (filter took-effect? cs))) faults))
          reads         (latest-by-node :read history)
          cleanups      (latest-by-node :cleanup history)
          missing-reads (vec (remove reads nodes))
          missing-state (vec (remove cleanups nodes))
          per-node      (into {}
                              (for [n nodes
                                    :when (contains? reads n)
                                    :let [p (check-node cs (reads n))]
                                    :when (seq p)]
                                [n p]))
          reference     (first (filter reads nodes))
          chain-ids     (fn [n] (get-in reads [n :topics config/chain-topic] []))
          diverged      (into {}
                              (for [n nodes
                                    :when (and (contains? reads n) reference (not= n reference))
                                    :let [d (es-checker/first-difference (chain-ids reference)
                                                                         (chain-ids n))]
                                    :when d]
                                [n d]))
          disagree      (completion-disagreements cs reads)
          compacts      (keep :compact-through (vals cleanups))
          target        (when (seq compacts) (apply max compacts))
          cleanup-bad   (if (seq acked-cycles) (cleanup-problems cleanups target) {})
          violation?    (or (seq per-node) (seq diverged) (seq disagree) (seq cleanup-bad))]
      {:valid?                            (cond violation? false
                                                (empty? nodes) :unknown
                                                (seq missing-reads) :unknown
                                                (empty? acked-cycles) :unknown
                                                (seq missing-state) :unknown
                                                (nil? target) :unknown
                                                (seq errors) :unknown
                                                (seq not-exercised) :unknown
                                                :else true)
       :faults-not-exercised              not-exercised
       :nodes-without-final-read          missing-reads
       :nodes-without-cleanup-state       missing-state
       :cycles                            (count cs)
       :cycles-with-acknowledged-request  (count acked-cycles)
       :acknowledged-by-fault             (frequencies (map :fault acked-cycles))
       :completed-after-heal              (count (filter :completion acked-cycles))
       :cycle-errors                      (es-checker/limited
                                           (for [c errors]
                                             (select-keys c [:fault :error :heal-error])))
       :compact-through-target            target
       :per-node-problems                 per-node
       :differs-from-first-node           diverged
       :completion-differs                disagree
       :cleanup-problems                  cleanup-bad
       :cleanup                           cleanups})))

(defn checker
  "A jepsen.checker/Checker for the checks above. `faults` is what `check-purge` takes."
  [faults]
  (reify checker/Checker
    (check [_ test history _opts]
      (check-purge (:nodes test) history faults))))
