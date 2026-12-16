(ns event-sorcerer.jepsen.checker
  "The three safety checks, applied to the final reads that every node answers after the last heal.

  1. Every acknowledged publish appears in its topic on every node.
  2. Each topic reads as the same sequence of ids on every node, with no id missing from one node
     that another node holds. Together with check 1 this is what \"gap-free and identical\" means
     here, because a client cannot see log indexes through the read API.
  3. No id appears twice in a topic, so an es-id that a client retried left exactly one entry.

  An id that a node returns but that no client ever tried to publish is also a failure.

  The result is :unknown, not valid, when some node has no final read to check."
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

(defn check-history
  "`nodes` and `topics` are the expected nodes and topics. `history` is the test's history."
  [nodes topics history]
  (let [writes         (filter #(= :write (:f %)) history)
        acked          (filter ok? writes)
        attempted-ids  (into #{} (comp (filter invoke?) (map (comp :id :value))) writes)
        acked-by-topic (reduce (fn [m op] (update m (:topic (:value op)) (fnil conj #{}) (:id (:value op))))
                               {} acked)
        retried-ids    (into #{} (comp (filter :retried) (map (comp :id :value))) writes)
        final-reads    (->> history
                            (filter #(and (= :read (:f %)) (ok? %)))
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
        retried-acked  (count (filter :retried acked))]
    {:valid?                (cond (not topic-valid?) false
                                  (seq missing-nodes) :unknown
                                  (empty? acked) :unknown
                                  :else true)
     :nodes-without-final-read missing-nodes
     :writes-attempted      (count attempted-ids)
     :writes-acknowledged   (count acked)
     :writes-indeterminate  (count (filter #(= :info (:type %)) writes))
     :writes-retried        (count retried-ids)
     :retried-then-acknowledged retried-acked
     :topics                per-topic}))

(defn checker
  "A jepsen.checker/Checker for the three checks above."
  [topics]
  (reify checker/Checker
    (check [_ test history _opts]
      (check-history (:nodes test) topics history))))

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
