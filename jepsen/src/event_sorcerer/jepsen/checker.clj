(ns event-sorcerer.jepsen.checker
  "The safety checks. The first three apply to the final reads that every node answers after the
  last heal.

  1. Every acknowledged publish appears in its topic on every node.
  2. Each topic reads as the same sequence of ids on every node, with no id missing from one node
     that another node holds. Together with check 1 this is what \"gap-free and identical\" means
     here, because a client cannot see log indexes through the read API.
  3. No id appears twice in a topic, so an es-id that a client retried left exactly one entry.

  An id that a node returns but that no client ever tried to publish is also a failure.

  Two more checks apply to the reads that clients make during the run, while faults are active.
  They assert only what ADR 0030 promises for a local read, and not linearizability:

  4. No read shows data that is later lost: every id that any read returned was attempted by some
     write, and appears in the converged state of the final reads. A write that was never
     acknowledged may be observed, so an :info or :fail write is fine, provided that it survives.
  5. One client never sees data go backward. For one client process reading one topic from one
     node, a later read contains every id that an earlier read showed. The check is per
     (process, node, topic) and never compares reads that different nodes served, because a local
     read may be stale, and a client that moves to a lagging node legitimately sees an older state.

  A read that failed, because its node was down, paused or partitioned, is ignored.

  The result is :unknown, not valid, when a check has nothing to examine: a node has no final
  read, no write was acknowledged, or no read during the run succeeded. It is also :unknown when
  the share of writes that were not acknowledged (failed or indeterminate) exceeds
  `max-unacknowledged-share`. Checks 1 to 3 require nothing of a write that was not acknowledged,
  so a run in which most writes crashed would otherwise pass without exercising the system."
  (:require [clojure.set :as set]
            [jepsen.checker :as checker]))

(defn- ok? [op] (= :ok (:type op)))
(defn- invoke? [op] (= :invoke (:type op)))

(defn- first-difference
  "The first index at which two sequences differ, with the element each has there (nil past its
  end), or nil if they are equal."
  [a b]
  (let [n (max (count a) (count b))]
    (some (fn [i]
            (let [x (get a i) y (get b i)]
              (when (not= x y) {:index i :a x :b y})))
          (range n))))

(defn- duplicates [ids]
  (->> (frequencies ids) (filter (fn [[_ n]] (> n 1))) (map key) sort vec))

(defn- limited [xs] (vec (take 20 xs)))

(defn- final? [op] (boolean (:final op)))

(defn check-reads-not-lost
  "Check 4. `attempted-ids` is the set of ids that some write tried. `final-reads` maps each node
  to its final topics map. `reads` are the ok reads, final and not. Returns {:valid? :unexpected
  :lost}, the last two each a map of topic to at most 20 ids. :valid? is :unknown when there is no
  final read to say what survived."
  [attempted-ids final-reads reads]
  (let [survivors  (fn [topic] (into #{} (mapcat #(get % topic)) (vals final-reads)))
        seen       (reduce (fn [m op]
                             (reduce (fn [m [topic ids]] (update m topic (fnil into #{}) ids))
                                     m (:topics (:value op))))
                           {} reads)
        unexpected (into {} (for [[topic ids] seen
                                  :let [u (remove attempted-ids ids)]
                                  :when (seq u)]
                              [topic (limited (sort u))]))
        lost       (when (seq final-reads)
                     (into {} (for [[topic ids] seen
                                    :let [gone (set/difference ids (survivors topic))]
                                    :when (seq gone)]
                                [topic (limited (sort gone))])))]
    {:valid?     (cond (or (seq unexpected) (seq lost)) false
                       (empty? final-reads) :unknown
                       :else true)
     :unexpected unexpected
     :lost       (or lost {})}))

(defn- topic-violations
  "The reads in `ops` (one process, one node, in history order) that lack an id which an earlier
  read of `topic` showed."
  [process node topic ops]
  (loop [reads (keep #(get-in % [:value :topics topic]) ops)
         n     0
         seen  #{}
         out   []]
    (if-let [[ids & more] (seq reads)]
      (let [gone (set/difference seen (set ids))]
        (recur more (inc n) (into seen ids)
               (cond-> out
                 (seq gone) (conj {:process process :node node :topic topic
                                   :read-number n :lost (limited (sort gone))}))))
      out)))

(defn check-monotonic-reads
  "Check 5. `reads` are the ok reads in history order. Returns {:valid? :violations}. Each
  violation names the process, node and topic, the position of the offending read among that
  key's reads, and the ids that an earlier read showed and this one lacks."
  [reads]
  (let [violations (for [[[process node] ops] (group-by (juxt :process (comp :node :value)) reads)
                         topic (distinct (mapcat (comp keys :topics :value) ops))
                         v     (topic-violations process node topic ops)]
                     v)]
    {:valid?     (empty? violations)
     :violations (limited violations)}))

(def default-max-unacknowledged-share
  "Faults make some writes fail or time out, and that is expected. A run where more than this share
  of writes ended that way is reported as :unknown."
  0.75)

(defn check-history
  "`nodes` and `topics` are the expected nodes and topics. `history` is the test's history.
  `max-unacknowledged-share` is the largest share of completed writes that may be failed or
  indeterminate before the result is :unknown."
  [nodes topics history max-unacknowledged-share]
  (let [writes         (filter #(= :write (:f %)) history)
        acked          (filter ok? writes)
        attempted-ids  (into #{} (comp (filter invoke?) (map (comp :id :value))) writes)
        acked-by-topic (reduce (fn [m op] (update m (:topic (:value op)) (fnil conj #{}) (:id (:value op))))
                               {} acked)
        retried-ids    (into #{} (comp (filter :retried) (map (comp :id :value))) writes)
        reads          (filter #(and (= :read (:f %)) (ok? %)) history)
        final-reads    (->> reads
                            (filter final?)
                            (reduce (fn [m op] (assoc m (:node (:value op)) (:topics (:value op)))) {}))
        missing-nodes  (vec (remove final-reads nodes))
        per-topic
        (into {}
              (for [topic topics]
                (let [seqs     (into {} (for [n nodes :when (contains? final-reads n)]
                                          [n (get-in final-reads [n topic] [])]))
                     acked-ids (get acked-by-topic topic #{})
                     reference (first (vals seqs))
                     lost      (into {} (for [[n ids] seqs
                                              :let [gone (set/difference acked-ids (set ids))]
                                              :when (seq gone)]
                                          [n (limited (sort gone))]))
                     dups      (into {} (for [[n ids] seqs :let [d (duplicates ids)] :when (seq d)]
                                          [n (limited d)]))
                     unexpected (into {} (for [[n ids] seqs
                                               :let [u (remove attempted-ids ids)]
                                               :when (seq u)]
                                           [n (limited u)]))
                     diverged  (into {} (for [[n ids] seqs
                                              :let [d (first-difference reference ids)]
                                              :when d]
                                          [n d]))]
                 [topic {:valid?          (and (empty? lost) (empty? dups)
                                               (empty? unexpected) (empty? diverged))
                         :entries         (into {} (for [[n ids] seqs] [n (count ids)]))
                         :acked           (count acked-ids)
                         :lost            lost
                         :duplicated      dups
                         :unexpected      unexpected
                         :differs-from-first-node diverged}])))
        topic-valid?   (every? :valid? (vals per-topic))
        retried-acked  (count (filter :retried acked))
        not-lost       (check-reads-not-lost attempted-ids final-reads reads)
        monotonic      (check-monotonic-reads reads)
        run-reads      (filter #(and (= :read (:f %)) (not (final? %)) (not (invoke? %))) history)
        completed      (remove invoke? writes)
        failed-count   (count (filter #(= :fail (:type %)) completed))
        info-count     (count (filter #(= :info (:type %)) completed))
        unacked-share  (if (seq completed)
                         (double (/ (+ failed-count info-count) (count completed)))
                         0.0)
        too-many-unacked? (> unacked-share max-unacknowledged-share)]
    {:valid?                (cond (not topic-valid?) false
                                  (false? (:valid? not-lost)) false
                                  (false? (:valid? monotonic)) false
                                  (seq missing-nodes) :unknown
                                  (empty? acked) :unknown
                                  (zero? (count (filter ok? run-reads))) :unknown
                                  too-many-unacked? :unknown
                                  :else true)
     :too-many-unacknowledged-writes? too-many-unacked?
     :unacknowledged-share  unacked-share
     :max-unacknowledged-share max-unacknowledged-share
     :writes-failed         failed-count
     :nodes-without-final-read missing-nodes
     :writes-attempted      (count attempted-ids)
     :writes-acknowledged   (count acked)
     :writes-indeterminate  info-count
     :writes-retried        (count retried-ids)
     :retried-then-acknowledged retried-acked
     :reads-during-run      {:ok     (count (filter ok? run-reads))
                             :failed (count (remove ok? run-reads))}
     :reads-not-lost        not-lost
     :monotonic-reads       monotonic
     :topics                per-topic}))

(defn checker
  "A jepsen.checker/Checker for the five checks above. The threshold for the unacknowledged
  share comes from the test's :max-unacknowledged-share option."
  [topics]
  (reify checker/Checker
    (check [_ test history _opts]
      (check-history (:nodes test) topics history
                     (get test :max-unacknowledged-share default-max-unacknowledged-share)))))

(def heal-fs "The nemesis operations that heal a partition." #{:stop-partition :stop-shape})

(def progress-window-ns "How long after a heal that a write must be acknowledged." (* 60 1000 1000 1000))

(defn heal-times
  "The completion time of every heal. The nemesis logs each operation twice, as an invocation and
  as a completion, both of type :info, so the operations of one kind are taken in pairs."
  [history]
  (->> history
       (filter #(and (= :nemesis (:process %)) (heal-fs (:f %))))
       (group-by :f)
       vals
       (mapcat #(map (comp :time last) (partition-all 2 %)))
       sort
       vec))

(defn check-progress
  "After every heal, some write must be acknowledged within `progress-window-ns`. A heal that is
  too close to the end of the load to give the window its full length is not assessed. The result
  is :unknown when heals happened but none could be assessed."
  [history]
  (let [writes      (filter #(= :write (:f %)) history)
        last-invoke (reduce max 0 (map :time (filter invoke? writes)))
        ok-times    (mapv :time (filter ok? writes))
        heals       (heal-times history)
        assessable  (filter #(<= (+ % progress-window-ns) last-invoke) heals)
        stalled     (remove (fn [h] (some #(and (> % h) (<= % (+ h progress-window-ns))) ok-times))
                            assessable)]
    {:valid?              (cond (seq stalled) false
                                (and (seq heals) (empty? assessable)) :unknown
                                :else true)
     :heals               (count heals)
     :heals-assessed      (count assessable)
     :stalled-heals-at-ns (vec stalled)}))

(defn progress-checker
  "A jepsen.checker/Checker for check-progress."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (check-progress history))))
