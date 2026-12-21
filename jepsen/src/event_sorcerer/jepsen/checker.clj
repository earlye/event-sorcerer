(ns event-sorcerer.jepsen.checker
  "The safety checks. Checks 1 to 6 apply to the writes and to the final reads that every node
  answers after the last heal.

  1. Every acknowledged publish appears in its topic on every node.
  2. Each topic reads as the same sequence of ids on every node, with no id missing from one node
     that another node holds. Together with check 1 this is what \"gap-free and identical\" means
     here, because a client cannot see log indexes through the read API.
  3. No id appears twice in a topic, so an es-id that a client retried left exactly one entry.
  4. An entry whose body is over --max-bundle-bytes never appears on any node, and is never
     acknowledged. The client sees a 413 for it and records :too-large.
  5. Every entry that a node returns has the body length that the client sent, and the body is
     the id followed by filler (see config/payload), so a large entry reads back intact.

  6. With large payloads on (see `checker`), an over-limit write ends as :fail :too-large, and an
     in-limit large write is never refused with :too-large or :client-error.

  An id that a node returns but that no client ever tried to publish is also a failure.

  A write that carried a TTL may be missing, as long as every node agrees: such an id is exempt
  from check 1, is dropped before check 2, and must be present on all nodes or on none.

  The checkpoint scenarios add two more checks. Every successful :peek, a read taken mid-run from the
  node that is catching up, must show no duplicate id and no id that no client tried to publish.
  And the run only counts if each node that fell behind or was wiped ended with a checkpoint
  installed (see `checkpoint-installed`), and at least one successful :peek came from such a node;
  otherwise the result is :unknown. They also add the ack checks, which are described with
  `check-acks`.

  Two more checks apply to the reads that clients make during the run, while faults are active.
  They assert only what ADR 0030 promises for a local read, and not linearizability:

  7. No read shows data that is later lost: every id that any read returned was attempted by some
     write, and appears in the converged state of the final reads. A write that was never
     acknowledged may be observed, so an :info or :fail write is fine, provided that it survives.
  8. One client never sees data go backward. For one client process reading one topic from one
     node, a later read contains every id that an earlier read showed. The check is per
     (process, node, topic) and never compares reads that different nodes served, because a local
     read may be stale, and a client that moves to a lagging node legitimately sees an older state.

  A read that failed, because its node was down, paused or partitioned, is ignored.

  The result is :unknown, not valid, when a check has nothing to examine: a node has no final
  read, no write was acknowledged, or no read during the run succeeded. It is also :unknown when
  the share of writes that were not acknowledged (failed or indeterminate) exceeds
  `max-unacknowledged-share`. Checks 1 to 3 require nothing of a write that was not acknowledged,
  so a run in which most writes crashed would otherwise pass without exercising the system. With
  large payloads on, it is also :unknown when an over-limit write is indeterminate or no in-limit
  large write was acknowledged. With the checkpoint scenarios, it is also :unknown unless a node
  that fell behind or was wiped ended with a checkpoint installed and a :peek came from it."
  (:require [clojure.set :as set]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.membership-checker :as membership]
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
  "Check 7. `attempted-ids` is the set of ids that some write tried. `final-reads` maps each node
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
  "Check 8. `reads` are the ok reads in history order. Returns {:valid? :violations}. Each
  violation names the process, node and topic, the position of the offending read among that
  key's reads, and the ids that an earlier read showed and this one lacks."
  [reads]
  (let [violations (for [[[process node] ops] (group-by (juxt :process (comp :node :value)) reads)
                         topic (distinct (mapcat (comp keys :topics :value) ops))
                         v     (topic-violations process node topic ops)]
                     v)]
    {:valid?     (empty? violations)
     :violations (limited violations)}))

(defn- attempted-write-ids
  "The ids of every write that a client tried to publish."
  [history]
  (into #{}
        (comp (filter #(and (= :write (:f %)) (invoke? %)))
              (map (comp :id :value)))
        history))

(defn expirable-ids
  "The ids of the writes that asked for a TTL, which the cluster may have expired by the final
  reads."
  [history]
  (into #{}
        (comp (filter #(and (= :write (:f %)) (invoke? %)))
              (keep (fn [op] (when (:ttl (:value op)) (:id (:value op))))))
        history))

(defn expiry-mismatches
  "The ids in `expirable` that some nodes hold and others do not, sorted. Expiry is driven by the
  log, so every node must agree on it. `seqs` is a map of node to the ids that it read."
  [expirable seqs]
  (let [held (map (fn [[_ ids]] (set/intersection expirable (set ids))) seqs)]
    (if (empty? held)
      []
      (vec (sort (set/difference (apply set/union held) (apply set/intersection held)))))))

(defn peek-violations
  "Checks the successful :peek reads, which a client took from the catching-up node mid-run: a
  topic must not list an id twice or list an id that no client tried to publish. Nothing else is
  checked, because a mid-run read can legitimately lag. Returns {:peeks :problems}, where
  :problems has one map per bad topic read."
  [attempted-ids history]
  (let [peeks (filter #(and (= :peek (:f %)) (ok? %)) history)]
    {:peeks    (count peeks)
     :problems (vec (for [op                 peeks
                          [topic ids]        (:topics (:value op))
                          :let [dups       (duplicates ids)
                                unexpected (remove attempted-ids ids)]
                          :when (or (seq dups) (seq unexpected))]
                      {:node       (:node (:value op))
                       :topic      topic
                       :duplicated (limited dups)
                       :unexpected (limited unexpected)}))}))

(defn checkpoint-targets
  "The nodes that the nemesis made fall behind or wiped, as {:node :fell-behind-index
  :leader-purged}, taken from the completed :resume-follower and :wipe-rejoin operations.
  :fell-behind-index is the last log index that the node had applied (-1 for a wiped node), and
  :leader-purged is how far the leader's log had been compacted when the node came back."
  [history]
  (->> history
       (filter #(and (= :nemesis (:process %))
                     (#{:resume-follower :wipe-rejoin} (:f %))
                     (:node (:value %))))
       (mapv :value)))

(defn checkpoint-installed
  "For each of `targets` (see `checkpoint-targets`), whether the log can no longer have served it
  and it holds a checkpoint. That needs the leader's log compacted past where the node stopped,
  so catching up from the log was impossible, and the node itself reporting a checkpoint and a
  purge past that point. `final-metrics` maps a node to its {:snapshot :purged} indexes after the
  last heal. Returns one map per target with :installed? set."
  [targets final-metrics]
  (vec (for [{:keys [node fell-behind-index leader-purged] :as target} targets
             :let [{:keys [snapshot purged]} (get final-metrics node)
                   past? (fn [index] (and (some? index) (> index fell-behind-index)))]]
         (assoc target
                :snapshot snapshot
                :purged purged
                :installed? (boolean (and (some? snapshot) (past? purged) (past? leader-purged)))))))

(def default-max-unacknowledged-share
  "Faults make some writes fail or time out, and that is expected. A run where more than this share
  of writes ended that way is reported as :unknown."
  0.75)

(defn check-history
  "`nodes` and `topics` are the expected nodes and topics. `history` is the test's history.
  `large-payloads?` turns on check 6. `max-unacknowledged-share` is the largest share of completed
  writes that may be failed or indeterminate before the result is :unknown. `monotonic?` turns on
  check 8; it is false in membership mode, where a node that the test wipes and rejoins legitimately
  starts again from an empty state."
  ([nodes topics history large-payloads?]
   (check-history nodes topics history large-payloads? default-max-unacknowledged-share))
  ([nodes topics history large-payloads? max-unacknowledged-share]
   (check-history nodes topics history large-payloads? max-unacknowledged-share true))
  ([nodes topics history large-payloads? max-unacknowledged-share monotonic?]
  (let [writes         (filter #(= :write (:f %)) history)
        acked          (filter ok? writes)
        expirable      (expirable-ids history)
        attempted-ids  (into (membership/probe-ids (membership/steps history))
                             (attempted-write-ids history))
        acked-by-topic (reduce (fn [m op] (update m (:topic (:value op)) (fnil conj #{}) (:id (:value op))))
                               {} acked)
        sizes          (into {} (comp (filter invoke?) (map :value)
                                      (map (fn [v] [(:id v) (or (:size v) config/id-length)])))
                             writes)
        over-limit-ids (into #{} (comp (filter invoke?) (map :value)
                                       (filter #(and (:size %) (config/over-limit? (:size %))))
                                       (map :id))
                             writes)
        over-limit-acked (->> acked (map :value) (filter #(contains? over-limit-ids (:id %)))
                              (map :id) sort limited)
        completed-large (->> writes (remove invoke?) (filter #(:size (:value %))))
        over-limit-bad (->> completed-large
                            (filter #(config/over-limit? (:size (:value %))))
                            (remove #(or (= :info (:type %))
                                         (and (= :fail (:type %))
                                              (contains? #{:too-large :no-leader} (:error %)))))
                            (map (comp :id :value)) sort limited)
        over-limit-indeterminate (->> completed-large
                                      (filter #(and (config/over-limit? (:size (:value %)))
                                                    (= :info (:type %))))
                                      (map (comp :id :value)) sort limited)
        in-limit-refused (->> completed-large
                              (remove #(config/over-limit? (:size (:value %))))
                              (filter #(and (= :fail (:type %))
                                            (#{:too-large :client-error} (:error %))))
                              (map (comp :id :value)) sort limited)
        large-acked    (count (filter #(and (:size (:value %))
                                            (not (config/over-limit? (:size (:value %)))))
                                      acked))
        retried-ids    (into #{} (comp (filter :retried) (map (comp :id :value))) writes)
        reads          (filter #(and (= :read (:f %)) (ok? %)) history)
        final-reads    (->> reads
                            (filter final?)
                            (reduce (fn [m op] (assoc m (:node (:value op)) (:topics (:value op)))) {}))
        final-lengths  (->> reads
                            (filter final?)
                            (reduce (fn [m op] (assoc m (:node (:value op)) (:lengths (:value op)))) {}))
        missing-nodes  (vec (remove final-reads nodes))
        per-topic
        (into {}
              (for [topic topics]
                (let [seqs     (into {} (for [n nodes :when (contains? final-reads n)]
                                          [n (get-in final-reads [n topic] [])]))
                     acked-ids (get acked-by-topic topic #{})
                     reference (first (vals seqs))
                     lost      (into {} (for [[n ids] seqs
                                              :let [gone (set/difference acked-ids expirable (set ids))]
                                              :when (seq gone)]
                                          [n (limited (sort gone))]))
                     dups      (into {} (for [[n ids] seqs :let [d (duplicates ids)] :when (seq d)]
                                          [n (limited d)]))
                     unexpected (into {} (for [[n ids] seqs
                                               :let [u (remove attempted-ids ids)]
                                               :when (seq u)]
                                           [n (limited u)]))
                     over-applied (into {} (for [[n ids] seqs
                                                 :let [o (filter over-limit-ids ids)]
                                                 :when (seq o)]
                                             [n (limited o)]))
                     corrupted (into {} (for [[n ids] seqs
                                              :let [lens (get-in final-lengths [n topic])
                                                    bad  (for [id (distinct ids)
                                                               :let [want (get sizes id)
                                                                     got  (get lens id)]
                                                               :when (and want (not= want got))]
                                                           {:id id :expected want :read got})]
                                              :when (seq bad)]
                                          [n (limited bad)]))
                     kept      (fn [ids] (vec (remove expirable ids)))
                     diverged  (into {} (for [[n ids] seqs
                                              :let [d (first-difference (kept reference) (kept ids))]
                                              :when d]
                                          [n d]))
                     expiry-gaps (expiry-mismatches expirable seqs)]
                 [topic {:valid?          (and (empty? lost) (empty? dups)
                                               (empty? unexpected) (empty? diverged)
                                               (empty? expiry-gaps)
                                               (empty? over-applied) (empty? corrupted))
                         :entries         (into {} (for [[n ids] seqs] [n (count ids)]))
                         :acked           (count acked-ids)
                         :lost            lost
                         :duplicated      dups
                         :unexpected      unexpected
                         :over-limit-applied over-applied
                         :corrupted       corrupted
                         :differs-from-first-node diverged
                         :expired-on-some-nodes-only expiry-gaps}])))
        topic-valid?   (and (every? :valid? (vals per-topic)) (empty? over-limit-acked)
                            (or (not large-payloads?)
                                (and (empty? over-limit-bad) (empty? in-limit-refused))))
        retried-acked  (count (filter :retried acked))
        ;; A write with a TTL may be seen by a read and expired by the final reads, and that is
        ;; neither lost data nor data going backward, so checks 7 and 8 leave those ids out.
        ;; Final reads also carry the projection type, which checks 7 and 8 do not cover.
        stable-reads   (map (fn [op] (update-in op [:value :topics]
                                                #(-> % (select-keys topics)
                                                     (update-vals (fn [ids] (vec (remove expirable ids)))))))
                            reads)
        not-lost       (check-reads-not-lost attempted-ids final-reads stable-reads)
        monotonic      (if monotonic?
                         (check-monotonic-reads stable-reads)
                         {:valid? :unknown :skipped "membership mode"})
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
                                  (empty? nodes) :unknown
                                  (seq missing-nodes) :unknown
                                  (empty? acked) :unknown
                                  (zero? (count (filter ok? run-reads))) :unknown
                                  too-many-unacked? :unknown
                                  (and large-payloads?
                                       (or (seq over-limit-indeterminate) (zero? large-acked)))
                                  :unknown
                                  :else true)
     :too-many-unacknowledged-writes? too-many-unacked?
     :unacknowledged-share  unacked-share
     :max-unacknowledged-share max-unacknowledged-share
     :writes-failed         failed-count
     :over-limit-acknowledged over-limit-acked
     :nodes-without-final-read missing-nodes
     :writes-attempted      (count attempted-ids)
     :writes-acknowledged   (count acked)
     :writes-indeterminate  info-count
     :writes-over-limit     (count over-limit-ids)
     :writes-too-large      (count (filter #(= :too-large (:error %)) writes))
     :large-writes-acknowledged large-acked
     :over-limit-not-too-large over-limit-bad
     :over-limit-indeterminate over-limit-indeterminate
     :in-limit-refused      in-limit-refused
     :writes-retried        (count retried-ids)
     :retried-then-acknowledged retried-acked
     :reads-during-run      {:ok     (count (filter ok? run-reads))
                             :failed (count (remove ok? run-reads))}
     :reads-not-lost        not-lost
     :monotonic-reads       monotonic
     :topics                per-topic})))

(defn final-metrics
  "Each node's {:snapshot :purged :last-applied} from the :metrics operations after the last heal,
  as a map of node to that map."
  [history]
  (->> history
       (filter #(and (= :metrics (:f %)) (ok? %)))
       (reduce (fn [m op] (assoc m (:node (:value op)) (:value op))) {})))

(defn with-checkpoint-checks
  "Adds the checkpoint scenarios' checks to `result`, the result of `check-history`: the :peeks
  verdict and the :checkpoint precondition. A failed peek makes the run invalid. A run that
  passes the other checks is :unknown unless every node that fell behind or was wiped shows an
  installed checkpoint, and at least one successful :peek came from such a node after the nemesis
  had named it (the peek's :target? is true), so it never passes without having covered
  catch-up."
  [result history]
  (let [peeks        (peek-violations (attempted-write-ids history) history)
        targets      (checkpoint-installed (checkpoint-targets history) (final-metrics history))
        installed?   (boolean (and (seq targets) (every? :installed? targets)))
        target-nodes (set (map :node targets))
        peeked?      (boolean (some #(and (= :peek (:f %)) (ok? %)
                                          (:target? (:value %))
                                          (target-nodes (:node (:value %))))
                                    history))]
    (assoc result
           :peeks (assoc peeks :valid? (empty? (:problems peeks)) :from-target? peeked?)
           :checkpoint {:installed? installed? :targets targets}
           :valid? (cond (false? (:valid? result)) false
                         (seq (:problems peeks)) false
                         (not installed?) :unknown
                         (not peeked?) :unknown
                         :else (:valid? result)))))

;; ---------------------------------------------------------------------------------------------
;; Acks and consumer positions in the checkpoint scenarios
;;
;; Acks go to the reserved topic es.acks, and apply() raises the consumer's row in es.consumers to
;; the position of the acked event (docs/adr/0019-acks-live-on-the-reserved-es-acks-topic.md,
;; docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md). A node that installs a
;; checkpoint must end with the same rows as the other members, and an ack that was written while
;; the transfer ran must be neither lost nor applied twice. The checks, on the final :positions
;; reads of every node and on the quick ones taken from the catching-up node:
;;
;;   1. Every acknowledged ack is in es.acks on every node, and no ack is in it twice (an ack that
;;      the apply step ran twice would be there twice). An id that no client tried to publish is a
;;      failure too, and so is es.acks listing a different sequence on one node than on another.
;;   2. Every consumer that has an acknowledged ack has a row on every node, and every node holds
;;      the same position for it. No row names a consumer that never sent an ack. A position is
;;      the highest acked position, so an ack that applied twice is invisible in a row; check 1
;;      covers it.
;;   3. A node's position never goes back and its row never disappears: if a read finished before
;;      another read of the same node started, and the first holds a row, the second holds that
;;      row at the same position or a higher one. Only reads that the checker can trust to
;;      come from a surviving store count: the final reads and the quick reads from the node that
;;      the nemesis had already named as catching up.
;;
;; The read API does not show log positions, so the checker cannot compute a position from the
;; acked event. It can only show that the members agree, and that a position held once is kept.
;; The result is :unknown without a final read from every node, without an acknowledged ack, or
;; when no acknowledged ack was written during the transfer (see `transfer-window`), or when no
;; quick read from the catching-up node succeeded, since check 3 would then compare nothing.

(def transfer-grace-ns
  "How long after the last catch-up operation that an ack still counts as written during the
  transfer: a checkpoint transfer may go on after the nemesis has moved to its next step."
  (* 15 1000 1000 1000))

(defn transfer-window
  "The time range [start end], in nanoseconds of test time, in which a node was catching up from a
  checkpoint, from the nemesis operations in `history`, or nil when there were none. It starts
  when the follower resumed or the wipe began, and ends `transfer-grace-ns` after the last
  catch-up operation (the resume, the interruption of the transfer, the heal of that interruption
  or the end of the rejoin)."
  [history]
  (let [nemesis (filter #(= :nemesis (:process %)) history)
        times   (fn [fs] (keep #(when (and (fs (:f %)) (:time %)) (:time %)) nemesis))
        starts  (times #{:resume-follower :wipe-rejoin})
        ends    (times #{:resume-follower :interrupt-transfer :heal-interrupt :wipe-rejoin})]
    (when (and (seq starts) (seq ends))
      [(apply min starts) (+ (apply max ends) transfer-grace-ns)])))

(defn position-regressions
  "The places where a node's consumer position went back or its row vanished. `polls` is the
  :value of the position reads to compare. Two reads of one node are compared only when the first
  finished before the second started, so that overlapping reads are never ordered. Returns up to
  20 maps of :node, :consumer, :earlier and :later (nil when the row was gone)."
  [polls]
  (vec (take 20
             (for [[node reads] (group-by :node polls)
                   a            reads
                   b            reads
                   :when        (< (:finished-ms a) (:started-ms b))
                   [consumer earlier] (:consumers a)
                   :let         [later (get (:consumers b) consumer)]
                   :when        (or (nil? later) (neg? (compare later earlier)))]
               {:node node :consumer consumer :earlier earlier :later later}))))

(defn check-acks
  "The ack checks above, on `history`, for the expected `nodes`. Returns a map with :valid? and
  the counts and violations that it was built from."
  [nodes history]
  (let [ack-ops        (filter #(and (= :ack (:f %)) (not (invoke? %)) (:id (:value %))) history)
        acked          (filter ok? ack-ops)
        attempted-ids  (into #{} (map (comp :id :value)) ack-ops)
        acked-ids      (into #{} (map (comp :id :value)) acked)
        attempted-cons (into #{} (map (comp :consumer :value)) ack-ops)
        acked-cons     (into #{} (map (comp :consumer :value)) acked)
        finals         (->> history
                            (filter #(and (= :positions (:f %)) (ok? %) (:final? (:value %))))
                            (reduce (fn [m op] (assoc m (:node (:value op)) (:value op))) {}))
        missing-nodes  (vec (remove finals nodes))
        present        (filter finals nodes)
        reference      (first present)
        per-node       (fn [f] (into {} (for [n present :let [r (f (finals n))] :when (seq r)]
                                          [n (limited r)])))
        lost-acks      (per-node #(sort (set/difference acked-ids (set (:acks %)))))
        dup-acks       (per-node #(duplicates (:acks %)))
        unexpected-acks (per-node #(remove attempted-ids (:acks %)))
        diverged-acks  (into {} (for [n present
                                      :let [d (first-difference (:acks (finals reference))
                                                                (:acks (finals n)))]
                                      :when d]
                                  [n d]))
        lost-positions (per-node #(sort (set/difference acked-cons (set (keys (:consumers %))))))
        unexpected-cons (per-node #(sort (remove attempted-cons (keys (:consumers %)))))
        diverged-positions
        (into {} (for [n present
                       :let [mine (:consumers (finals n))
                             ref  (:consumers (finals reference))
                             d    (for [c (sort (set/union (set (keys mine)) (set (keys ref))))
                                        :when (not= (get mine c) (get ref c))]
                                    {:consumer c :here (get mine c) :first-node (get ref c)})]
                       :when (seq d)]
                   [n (limited d)]))
        polls          (->> history
                            (filter #(and (= :positions (:f %)) (ok? %)
                                          (or (:final? (:value %)) (:target? (:value %)))))
                            (map :value))
        regressions    (position-regressions polls)
        window         (transfer-window history)
        in-window      (if window
                         (count (filter #(<= (first window) (:time %) (second window)) acked))
                         0)
        violations?    (boolean (some seq [lost-acks dup-acks unexpected-acks diverged-acks
                                           lost-positions unexpected-cons diverged-positions
                                           regressions]))]
    {:valid?                 (cond violations? false
                                   (empty? nodes) :unknown
                                   (seq missing-nodes) :unknown
                                   (empty? acked) :unknown
                                   (zero? in-window) :unknown
                                   (zero? (count (filter :target? polls))) :unknown
                                   :else true)
     :nodes-without-final-read missing-nodes
     :acks-attempted         (count attempted-ids)
     :acks-acknowledged      (count acked-ids)
     :acks-during-transfer   in-window
     :transfer-window-ns     window
     :position-reads-from-target (count (filter :target? polls))
     :acks-per-node          (into {} (for [n present] [n (count (:acks (finals n)))]))
     :positions-per-node     (into {} (for [n present] [n (:consumers (finals n))]))
     ;; Violations.
     :lost-acks              lost-acks
     :duplicated-acks        dup-acks
     :unexpected-acks        unexpected-acks
     :acks-differ-from-first-node diverged-acks
     :consumers-without-a-row lost-positions
     :unexpected-consumers   unexpected-cons
     :positions-differ-from-first-node diverged-positions
     :position-regressions   regressions}))

(defn with-ack-checks
  "Adds the ack and consumer-position checks to `result`: the :acks verdict. A violation makes the
  run invalid. A run that passes the other checks is :unknown when the ack checks could not
  decide."
  [result history nodes]
  (let [acks (check-acks nodes history)]
    (assoc result
           :acks acks
           :valid? (cond (false? (:valid? result)) false
                         (false? (:valid? acks)) false
                         (not= true (:valid? result)) (:valid? result)
                         :else (:valid? acks)))))

(defn checker
  "A jepsen.checker/Checker for the checks above. `large-payloads?` is the test's --large-payloads
  flag. The threshold comes from the test's :max-unacknowledged-share option. In membership mode
  the final reads are required only from the voters that the last metrics poll shows, because a
  node that was removed, or never joined, holds no promise about the writes. Check 8 is off in
  membership mode and in the checkpoint-wipe scenario, where a node starts again from an empty
  state. With :require-checkpoint? the checkpoint scenarios' checks apply too, and so do the ack
  checks."
  ([topics large-payloads?] (checker topics large-payloads? {}))
  ([topics large-payloads? {:keys [require-checkpoint?]}]
   (reify checker/Checker
     (check [_ test history _opts]
       (cond-> (check-history (if (:membership? test)
                                (membership/final-member-hosts (:nodes test) history)
                                (:nodes test))
                              topics history large-payloads?
                              (get test :max-unacknowledged-share
                                   default-max-unacknowledged-share)
                              (not (or (:membership? test)
                                       (= "checkpoint-wipe" (:scenario test)))))
         require-checkpoint? (with-checkpoint-checks history)
         require-checkpoint? (with-ack-checks history (:nodes test)))))))

;; ---------------------------------------------------------------------------------------------
;; Mixed-consensus workload
;;
;; Every :write-row upserts one new row of an optional-consensus projection type, tagged with the
;; write mode that the client chose, :required or :bypass
;; (docs/adr/0024-optional-consensus-lets-each-write-choose.md). The promise of each mode:
;;
;;   :required  An acknowledged write is durable and is on every node after the heal, the same
;;              way on each node. Losing one is a violation.
;;   :bypass    The ack comes after the leader's local commit only
;;              (docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md). The leader
;;              pushes the row to followers on a best-effort basis, and the row is lost if the
;;              leader changes first. Losing an acknowledged bypassed row is expected, and so is
;;              a node that lacks a row that another node holds. A row that is present must still
;;              be one that a client wrote, and must appear once.
;;
;; The checker tells a lost bypassed row from a lost required one by the mode tag in the history,
;; never by what a node returns. Each row is a distinct entity at source index 1, so no write
;; can be skipped by the ordering guard because of another. A read returns rows in es-id order, so
;; comparing the required rows between nodes in that order detects a required row that one node
;; lacks. It says nothing about log order, which a client cannot see through the read API.
;; Whether a client should learn that a bypassed write was lost is an open question in
;; issues/resolved/resolved-01a27b05-be50-7196-b278-6fa03b4d8e55-jepsen-bypass-optional-consensus-writes.md.

(defn check-mixed-history
  "`nodes` is the expected nodes, `projection` the projection type's name. `history` is the test's
  history. Reports bypassed losses and disagreement without failing the run for them."
  [nodes projection history]
  (let [writes         (filter #(= :write-row (:f %)) history)
        mode-of        (into {} (comp (filter invoke?) (map :value) (map (juxt :id :mode))) writes)
        acked-ids      (fn [mode] (into #{} (comp (filter ok?) (map (comp :id :value))
                                                  (filter #(= mode (mode-of %))))
                                        writes))
        acked-required (acked-ids :required)
        acked-bypassed (acked-ids :bypass)
        required?      #(= :required (mode-of %))
        final-reads    (->> history
                            (filter #(and (= :read (:f %)) (ok? %)
                                          (contains? (:topics (:value %)) projection)))
                            (reduce (fn [m op] (assoc m (:node (:value op))
                                                      (get (:topics (:value op)) projection)))
                                    {}))
        missing-nodes  (vec (remove final-reads nodes))
        seqs           (into {} (for [n nodes :when (contains? final-reads n)]
                                  [n (final-reads n)]))
        required-seqs  (update-vals seqs #(filterv required? %))
        reference      (get required-seqs (first (filter required-seqs nodes)))
        per-node       (fn [f] (into {} (for [[n ids] seqs :let [r (f ids)] :when (seq r)]
                                          [n (limited r)])))
        lost-required  (per-node #(sort (set/difference acked-required (set %))))
        lost-bypassed  (per-node #(sort (set/difference acked-bypassed (set %))))
        dups           (per-node duplicates)
        invented       (per-node #(remove mode-of %))
        diverged       (into {} (for [[n ids] required-seqs
                                      :let [d (first-difference reference ids)]
                                      :when d]
                                  [n d]))
        valid-so-far?  (and (empty? lost-required) (empty? dups) (empty? invented)
                            (empty? diverged))]
    {:valid?                (cond (not valid-so-far?) false
                                  (seq missing-nodes) :unknown
                                  (empty? acked-required) :unknown
                                  :else true)
     :nodes-without-final-read missing-nodes
     :required-acknowledged (count acked-required)
     :bypassed-acknowledged (count acked-bypassed)
     :entries               (into {} (for [[n ids] seqs] [n (count ids)]))
     ;; Violations.
     :lost-required         lost-required
     :duplicated            dups
     :invented              invented
     :required-differs-from-first-node diverged
     ;; Expected under the bypass promise, so reported but never a failure.
     :lost-bypassed         lost-bypassed
     :bypassed-lost-count   (count (set/difference acked-bypassed
                                                   (into #{} (mapcat val) seqs)))}))

(defn mixed-checker
  "A jepsen.checker/Checker for the mixed-consensus rules above."
  [projection]
  (reify checker/Checker
    (check [_ test history _opts]
      (check-mixed-history (:nodes test) projection history))))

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

(defn node-fault-events
  "The completions of the nemesis operations that pause, resume, kill or start nodes, in time
  order. A completion carries a map of node to outcome, such as {\"n1\" :paused}; an invocation
  carries the target, such as :primaries, and is left out."
  [history]
  (->> history
       (filter #(and (= :nemesis (:process %))
                     (#{:pause :resume :kill :start} (:f %))
                     (map? (:value %))))
       (sort-by :time)))

(defn nodes-down-at
  "The nodes that are paused or killed at time `t`, according to the completions in `events`."
  [events t]
  (let [nodes-with (fn [outcome value] (keep (fn [[n o]] (when (= outcome o) n)) value))]
    (->> events
         (take-while #(<= (:time %) t))
         (reduce (fn [down {:keys [f value]}]
                   (case f
                     :pause  (into down (map (fn [n] [:paused n])) (nodes-with :paused value))
                     :resume (apply disj down (map (fn [n] [:paused n]) (nodes-with :resumed value)))
                     :kill   (into down (map (fn [n] [:killed n])) (nodes-with :killed value))
                     :start  (apply disj down (map (fn [n] [:killed n]) (nodes-with :started value)))))
                 #{})
         (map second)
         set)))

(defn check-progress
  "After every heal, some write must be acknowledged within `progress-window-ns`. A heal is not
  assessed when it is too close to the end of the load to give the window its full length, or when
  more than a minority of the `node-count` nodes are still paused or killed at the heal, because
  no write can be acknowledged until enough of them come back. The result is :unknown when heals
  happened but none could be assessed."
  [history node-count]
  (let [writes       (filter #(= :write (:f %)) history)
        last-invoke  (reduce max 0 (map :time (filter invoke? writes)))
        ok-times     (mapv :time (filter ok? writes))
        heals        (heal-times history)
        fault-events (node-fault-events history)
        quorum-down? (fn [h] (> (count (nodes-down-at fault-events h)) (quot (dec node-count) 2)))
        assessable   (filter #(and (<= (+ % progress-window-ns) last-invoke) (not (quorum-down? %)))
                             heals)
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
    (check [_ test history _opts]
      (check-progress history (count (:nodes test))))))
