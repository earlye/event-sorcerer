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
