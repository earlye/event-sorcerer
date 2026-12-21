(ns event-sorcerer.jepsen.membership-checker
  "The membership checks. They read two things in the history: the polls (ops with :f :metrics,
  whose value maps each answering host to its reduced metrics) and the steps (the membership
  requests that the nemesis ops of event-sorcerer.jepsen.membership-nemesis record in :steps).

  1. No two nodes report Leader in the same term.
  2. A learner that was added and not yet promoted is in no voter set that any node reports.
  3. Every membership that a node reports is one that the test committed or may have committed.
     A request that ended :info may or may not have taken effect, so its old and its new voter set
     are both accepted, and they stay accepted for the rest of the run, even after a later poll
     shows which one took effect. A report that matches neither is a failure. The end-of-run check
     accepts the last acknowledged set and the new set of every :info change.
  4. After each acknowledged change, some node reports exactly that voter set, until the next
     change starts or the convergence window ends.
  5. /init on a node that already holds the group answers initialized: false.
  6. No write is acknowledged while the leader and the learners are partitioned from two of the
     three voters.
  7. At the end, the voters report the last committed membership, and a node that was wiped and
     rejoined reports it too, under its new id.

  Times are the nanoseconds of the history's :time. A check with nothing to examine, such as no
  acknowledged change, is :unknown and not valid."
  (:require [clojure.set :as set]
            [jepsen.checker :as checker]))

(def sec (* 1000 1000 1000))
(def convergence-window-ns "How long after a change that the metrics may take to show it." (* 30 sec))
(def min-window-ns "A shorter gap between two changes is not assessed." (* 5 sec))

(defn- limited [xs] (vec (take 20 xs)))

(defn polls
  "The completed polls in time order."
  [history]
  (->> history
       (filter #(and (= :metrics (:f %)) (= :ok (:type %))))
       (sort-by :time)
       vec))

(defn steps
  "The steps that the membership nemesis recorded, in start order."
  [history]
  (->> history
       (filter #(and (= :nemesis (:process %))
                     (contains? #{:membership :learner-probe} (:f %))))
       (mapcat :steps)
       (sort-by :start-ns)
       vec))

(defn voter-changes
  "The steps that may have changed the voter set."
  [steps]
  (filterv #(and (contains? #{:promote :remove-voters} (:action %))
                 (contains? #{:ok :info} (:outcome %)))
           steps))

(defn- leader-entry [p]
  (->> (vals (:value p))
       (filter #(and (= "Leader" (:state %)) (seq (:configs %))))
       (sort-by #(or (:term %) 0))
       last))

(defn initial-voters
  "The voter set in the first poll that reports one, taken from the leader when there is one."
  [polls]
  (some (fn [p]
          (when-let [e (or (leader-entry p)
                           (first (filter (comp seq :configs) (vals (:value p)))))]
            (set (first (:configs e)))))
        polls))

(defn check-leaders
  "No two nodes report Leader in the same term."
  [polls]
  (let [by-term (reduce (fn [m p]
                          (reduce (fn [m e]
                                    (if (= "Leader" (:state e))
                                      (update m (:term e) (fnil conj #{}) (:id e))
                                      m))
                                  m (vals (:value p))))
                        {} polls)
        bad     (into (sorted-map) (filter (fn [[_ ids]] (> (count ids) 1))) by-term)]
    {:valid?                (cond (seq bad) false
                                  (or (empty? polls) (empty? by-term)) :unknown
                                  :else true)
     :terms-with-leaders    (count by-term)
     :terms-with-two-leaders bad}))

(defn learner-windows
  "For each learner that the test added, the time of the add and the start of the first later
  promote of that id that was :ok or :info, or Long/MAX_VALUE if none. A promote that failed does
  not end the window, because it did not make the learner a voter. An id that was already a voter
  is not a learner."
  [steps]
  (for [a steps
        :when (and (= :add-learner (:action a)) (contains? #{:ok :info} (:outcome a)))
        id (:ids a)
        :when (not (contains? (:voters-before a) id))]
    {:id    id
     :from  (:start-ns a)
     :until (->> steps
                 (filter #(and (= :promote (:action %))
                               (contains? #{:ok :info} (:outcome %))
                               (contains? (:ids %) id)
                               (>= (:start-ns %) (:start-ns a))))
                 (map :start-ns)
                 (apply min Long/MAX_VALUE))}))

(defn check-learners
  "A learner that was added and not yet promoted is in no config that any node reports. A promote
  counts from its start, because the new config can be reported before the request returns.
  The result is :unknown when no poll fell inside any window, because then nothing was examined.
  A poll in which no node reported a config examines nothing, so it does not count."
  [polls steps]
  (let [windows  (vec (learner-windows steps))
        in?      (fn [p w] (and (>= (:time p) (:from w)) (< (:time p) (:until w))))
        answered? (fn [p] (some (comp seq :configs) (vals (:value p))))
        examined (count (for [p polls w windows :when (and (answered? p) (in? p w))] [p w]))
        bad      (for [p polls
                       [host e] (:value p)
                       id (apply set/union #{} (:configs e))
                       w windows
                       :when (and (= id (:id w)) (in? p w))]
                   {:time (:time p) :node host :learner id})]
    {:valid?             (cond (seq bad) false
                               (or (empty? windows) (zero? examined)) :unknown
                               :else true)
     :learners-added     (count windows)
     :polls-in-window    examined
     :learner-in-voters  (limited bad)}))

(defn- voter-sets-at
  "The voter sets that a node may report at time `t`: the initial one, the result of every
  acknowledged change that started by `t`, and both the old and the new set of every change that
  ended :info. Both sets of an :info change stay accepted for every later poll, for the rest of
  the run. A later poll that shows one of them does not narrow the other out."
  [initial changes t]
  (reduce (fn [acc s]
            (if (<= (:start-ns s) t)
              (cond-> acc
                (:voters-after s) (conj (:voters-after s))
                (and (:voters-intended s)
                     (or (= :info (:outcome s)) (nil? (:voters-after s))))
                (conj (:voters-intended s)))
              acc))
          #{initial}
          changes))

(defn check-metrics
  "Every reported config is an accepted voter set, and each acknowledged change shows up in the
  metrics. The convergence window is not adjusted for the faults that run at the same time. A
  partition that cuts the new voters off from every poller, or a pause of the whole new set, makes
  the result false with no server defect, so read a never-converged failure as possibly caused
  by the harness and check it against the nemesis ops."
  [polls steps]
  (let [initial (initial-voters polls)
        changes (voter-changes steps)]
    (if (nil? initial)
      {:valid? :unknown :error "no poll reported a membership"}
      (let [mismatches (for [p polls
                             [host e] (:value p)
                             :let [valid (voter-sets-at initial changes (:time p))]
                             :when (some #(not (contains? valid (set %))) (:configs e))]
                         {:time (:time p) :node host :configs (mapv sort (:configs e))})
            acked      (filterv #(and (= :ok (:outcome %)) (:voters-after %)) changes)
            windows    (for [s acked
                             :let [e   (:end-ns s)
                                   nxt (first (filter #(> (:start-ns %) e) changes))
                                   hi  (min (if nxt (:start-ns nxt) Long/MAX_VALUE)
                                            (+ e convergence-window-ns))]
                             :when (>= (- hi e) min-window-ns)
                             :let [in (filter #(<= e (:time %) hi) polls)]
                             :when (seq in)]
                         {:step s :polls in})
            unconverged (for [{:keys [step polls]} windows
                              :let [v (:voters-after step)]
                              :when (not-any? (fn [p]
                                                (some #(= [v] (mapv set (:configs %)))
                                                      (vals (:value p))))
                                              polls)]
                          {:after-ns (:end-ns step) :expected (vec (sort v))})]
        {:valid?                  (cond (or (seq mismatches) (seq unconverged)) false
                                        (or (empty? acked) (empty? windows)) :unknown
                                        :else true)
         :changes-acknowledged    (count acked)
         :changes-indeterminate   (count (filter #(= :info (:outcome %)) changes))
         :windows-assessed        (count windows)
         :matches-no-accepted-set (limited mismatches)
         :never-converged         (limited unconverged)}))))

(defn check-init
  "/init on a node that holds the group answers initialized: false."
  [steps]
  (let [inits (filter #(and (= :init (:action %)) (= :ok (:outcome %))) steps)
        bad   (filter #(not (false? (:initialized %))) inits)]
    {:valid?       (cond (seq bad) false (empty? inits) :unknown :else true)
     :init-calls   (count inits)
     :initialized  (limited (map #(select-keys % [:node :initialized]) bad))}))

(defn probe-ids
  "The ids that the learner probe tried to publish. They are attempted writes: one of them may be
  stored without ever having been acknowledged."
  [steps]
  (into #{} (comp (filter #(= :learner-probe (:action %))) (mapcat :probe-ids)) steps))

(defn check-probe
  "No write that the probe sent through the leader or a learner is acknowledged. The leader's side
  holds one of the three voters, and the other two voters are on the other side. The result is
  :unknown unless at least one write was definitely not acknowledged, which means that the node
  refused it (a rejection, or a 500, 503 or 504) or did not answer. A write that failed in the
  harness or got any other status, such as a 404, shows nothing, so a run in which every write
  ended that way does not pass. Each probe also sends a control write through the leader before
  the partition. If a control write was not acknowledged, the probe cannot show that writes work
  when they should, and the result is :unknown."
  [steps]
  (let [probes   (filter #(= :learner-probe (:action %)) steps)
        acked    (into #{} (mapcat :acked) probes)
        results  (frequencies (map :result (mapcat :writes probes)))
        evidence (+ (get results :refused 0) (get results :no-answer 0))
        control? (every? #(= :acked (get-in % [:control :result])) probes)]
    {:valid?              (cond (seq acked) false
                                (or (zero? evidence) (not control?)) :unknown
                                :else true)
     :probes              (count probes)
     :writes-attempted    (count (probe-ids steps))
     :writes-acknowledged (limited (sort acked))
     :writes-refused      (get results :refused 0)
     :writes-no-answer    (get results :no-answer 0)
     :writes-errored      (get results :error 0)}))

(defn- last-nemesis-time [history]
  (reduce max 0 (map :time (filter #(= :nemesis (:process %)) history))))

(defn- last-entries
  "The latest reported entry of each host in `polls`, which are in time order."
  [polls]
  (reduce (fn [m p] (reduce (fn [m [h e]] (assoc m h e)) m (:value p))) {} polls))

(defn- accepted-final-sets
  "The voter sets that the end of the run may show: the last acknowledged set (or the initial one),
  and the intended set of every change that ended :info, whenever it started."
  [initial changes]
  (let [last-ok (last (filter #(and (= :ok (:outcome %)) (:voters-after %)) changes))
        base    (if last-ok #{(:voters-after last-ok)} #{initial})
        info    (filter #(= :info (:outcome %)) changes)]
    (into base (comp (keep :voters-intended)) info)))

(defn- removed-later? [steps rejoin]
  (some #(and (= :remove-voters (:action %))
              (contains? #{:ok :info} (:outcome %))
              (> (:start-ns %) (:start-ns rejoin))
              (contains? (:ids %) (:new-id rejoin)))
        steps))

(defn check-final
  "On the polls that start after the last nemesis operation: each voter that the leader reports
  shows one of the accepted voter sets, and each node that rejoined under a new id reports it,
  with its new id inside."
  [history polls steps]
  (let [initial  (initial-voters polls)
        changes  (voter-changes steps)
        finals   (filter #(> (:time %) (last-nemesis-time history)) polls)
        entries  (last-entries finals)
        leader   (->> (vals entries)
                      (filter #(and (= "Leader" (:state %)) (seq (:configs %))))
                      (sort-by #(or (:term %) 0)) last)
        accepted (accepted-final-sets initial changes)
        shows?   (fn [e] (and e (contains? accepted (first (:configs e)))
                              (= 1 (count (:configs e)))))
        voters   (when leader (set (keep (:nodes leader) (last (:configs leader)))))
        rejoins  (filter #(and (= :rejoin (:action %)) (= :ok (:outcome %))
                               (not (removed-later? steps %)))
                         steps)
        ;; A voter that answered in an earlier final poll but not in the last one has only a
        ;; stale report, so its convergence is not shown.
        silent   (when (seq finals)
                   (remove (set (keys (:value (last finals)))) voters))
        bad-voters (for [h (sort voters) :when (not (shows? (get entries h)))]
                     {:node h :reports (some-> (get entries h) :configs)})
        bad-rejoin (for [r rejoins
                         :let [e (get entries (:node r))]
                         :when (not (and (shows? e)
                                         (= (:new-id r) (:id e))
                                         (contains? (first (:configs e)) (:new-id r))))]
                     {:node (:node r) :new-id (:new-id r) :reports (some-> e :configs)})]
    {:valid?               (cond (or (empty? finals) (nil? leader) (nil? initial)) :unknown
                                 (or (seq bad-voters) (seq bad-rejoin)) false
                                 (seq silent) :unknown
                                 :else true)
     :final-polls          (count finals)
     :voters-silent-in-last-final-poll (vec (sort silent))
     :final-voters         (vec (sort voters))
     :voters-not-converged (limited bad-voters)
     :rejoined             (count rejoins)
     :rejoin-not-converged (limited bad-rejoin)}))

(defn final-member-hosts
  "The hosts that the last leader report names as voters, among `nodes`. The final reads must come
  from those. With no usable poll it is all of `nodes`. When only some of the voter ids resolve
  to a host it is all of `nodes`, so that a missing final read makes the result :unknown. When none
  resolve it is empty, which `check-history` reports as :unknown."
  [nodes history]
  (if-let [e (some leader-entry (rseq (polls history)))]
    (let [ids   (last (:configs e))
          hosts (set (keep (:nodes e) ids))]
      (cond (empty? hosts) []
            (< (count hosts) (count ids)) (vec nodes)
            :else (vec (filter hosts nodes))))
    (vec nodes)))

(defn check-nemesis-errors
  "A membership operation that threw is logged and completes with an :error, so the steps that it
  never reached are missing from the history. Any such operation makes the result :unknown,
  because the scenarios may not have been exercised."
  [history]
  (let [errored (filter #(and (= :nemesis (:process %))
                              (contains? #{:membership :learner-probe} (:f %))
                              (:error %))
                        history)]
    {:valid?  (if (seq errored) :unknown true)
     :errors  (count errored)
     :first   (limited (map #(select-keys % [:f :value :error]) errored))}))

(defn check-membership
  "All the membership checks over `history`."
  [history]
  (let [ps (polls history)
        ss (steps history)
        results {:leaders  (check-leaders ps)
                 :learners (check-learners ps ss)
                 :metrics  (check-metrics ps ss)
                 :init     (check-init ss)
                 :probe    (check-probe ss)
                 :final    (check-final history ps ss)
                 :nemesis  (check-nemesis-errors history)}
        count-of (fn [action] (count (filter #(= action (:action %)) ss)))]
    (assoc results
           :valid? (checker/merge-valid (map :valid? (vals results)))
           :polls (count ps)
           :skipped (count-of :skip)
           :abandoned (count-of :abandon-rejoin)
           :recycled (count-of :recycle)
           :steps (frequencies (map (juxt :action :outcome) ss)))))

(defn checker
  "A jepsen.checker/Checker for `check-membership`."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (check-membership history))))
