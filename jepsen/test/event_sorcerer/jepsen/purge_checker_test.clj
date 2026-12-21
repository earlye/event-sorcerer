(ns event-sorcerer.jepsen.purge-checker-test
  "Tests of the chain-purge checks in event-sorcerer.jepsen.purge-checker, on hand-built histories.
  Run them with `lein test` in jepsen/."
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.purge-checker :as pc]))

(def nodes ["n1" "n2"])

(defn id [n] (format "00000000-0000-0000-0000-%012d" n))

(defn chain-value
  "The :value of a completed :purge-cycle whose ids start at `base`. The root is base+1, the
  other acknowledged member is base+2, the decoys are base+3 and base+4, and the request is
  base+9. `overrides` is merged over the top level."
  ([base] (chain-value base {}))
  ([base overrides]
   (merge {:fault   :none
           :chain   {:root          (id (+ base 1))
                     :root-acked?   true
                     :attempted     (mapv #(id (+ base %)) [1 2 3 4])
                     :members-acked (mapv #(id (+ base %)) [1 2])
                     :decoys-acked  (mapv #(id (+ base %)) [3 4])}
           :request {:id (id (+ base 9)) :outcome :acked}
           :completion {:node "n1" :deleted 2}}
          overrides)))

(defn cycle-op [value]
  {:type :info :process :nemesis :f :purge-cycle :value value})

(defn read-op
  "A final read of `node`: the chain topic holds `ns` (numbers), and es.evict lists `completions`,
  a map of request number to the `deleted` total."
  [node ns completions]
  {:type :ok :f :read
   :value {:node node
           :topics {config/chain-topic (mapv id ns)}
           :evict-completions (update-keys completions id)}})

(defn cleanup-op
  ([node] (cleanup-op node {}))
  ([node overrides]
   {:type :ok :f :cleanup
    :value (merge {:node node :purged-through 20 :compact-through 18
                   :staged-checkpoint nil :staging-stale? false
                   :cleanup-enabled? true :settled? true}
                  overrides)}))

(defn good-history
  "One acknowledged purge that every node completed, with the decoys left and every node cleaned
  up."
  []
  [(cycle-op (chain-value 0))
   (read-op "n1" [3 4] {9 2})
   (read-op "n2" [3 4] {9 2})
   (cleanup-op "n1")
   (cleanup-op "n2" {:compact-through nil})])

(defn check [history] (pc/check-purge nodes (vec history)))

(deftest a-clean-run-is-valid
  (let [r (check (good-history))]
    (is (true? (:valid? r)) (pr-str r))
    (is (= 18 (:compact-through-target r)))
    (is (= {:none 1} (:acknowledged-by-fault r)))
    (is (= 1 (:completed-after-heal r)))))

(deftest purged-data-that-is-still-present-fails
  (let [r (check (-> (good-history) vec (assoc 2 (read-op "n2" [2 3 4] {9 2}))))]
    (is (false? (:valid? r)))
    (is (= [(id 2)] (get-in r [:per-node-problems "n2" :purged-data-still-present])))
    (is (nil? (get-in r [:per-node-problems "n1"])))))

(deftest a-node-that-brings-a-member-back-fails-without-a-completion-on-it
  (testing "a request that was acknowledged must have completed, so the member shows up twice"
    (let [r (check (-> (good-history) vec (assoc 2 (read-op "n2" [1 3 4] {}))))
          p (get-in r [:per-node-problems "n2"])]
      (is (false? (:valid? r)))
      (is (= [(id 1)] (:purged-data-still-present p)))
      (is (= [(id 9)] (:no-completion p))))))

(deftest a-lost-decoy-fails
  (let [r (check (-> (good-history) vec (assoc 1 (read-op "n1" [3] {9 2}))))]
    (is (false? (:valid? r)))
    (is (= [(id 4)] (get-in r [:per-node-problems "n1" :decoys-lost])))
    (is (contains? (:differs-from-first-node r) "n2"))))

(deftest an-id-no-cycle-wrote-and-a-duplicate-fail
  (let [r (check (-> (good-history) vec (assoc 1 (read-op "n1" [3 4 4 77] {9 2}))))
        p (get-in r [:per-node-problems "n1"])]
    (is (false? (:valid? r)))
    (is (= [(id 4)] (:duplicated p)))
    (is (= [(id 77)] (:unexpected p)))))

(deftest a-completion-that-counts-fewer-than-the-acknowledged-members-fails
  (let [r (check (-> (good-history) vec
                     (assoc 1 (read-op "n1" [3 4] {9 1}))
                     (assoc 2 (read-op "n2" [3 4] {9 1}))))]
    (is (false? (:valid? r)))
    (is (= [{:request (id 9) :deleted 1 :acknowledged-members 2}]
           (get-in r [:per-node-problems "n1" :completion-undercounts])))))

(deftest nodes-that-disagree-about-the-total-fail
  (let [r (check (-> (good-history) vec (assoc 2 (read-op "n2" [3 4] {9 5}))))]
    (is (false? (:valid? r)))
    (is (= {(id 9) {"n1" 2 "n2" 5}} (:completion-differs r)))))

(deftest residual-copies-fail-the-cleanup-check
  (testing "a node whose log is not purged through the target"
    (let [r (check (-> (good-history) vec (assoc 3 (cleanup-op "n1" {:purged-through 17}))))]
      (is (false? (:valid? r)))
      (is (= {:purged-through-behind {:purged-through 17 :target 18}}
             (get-in r [:cleanup-problems "n1"])))))
  (testing "a node with no purged index at all"
    (let [r (check (-> (good-history) vec (assoc 4 (cleanup-op "n2" {:purged-through nil
                                                                      :compact-through nil}))))]
      (is (false? (:valid? r)))
      (is (= {:purged-through nil :target 18}
             (get-in r [:cleanup-problems "n2" :purged-through-behind])))))
  (testing "stale or leftover staging, and a node with no cleanup loop"
    (let [r (check (-> (good-history) vec
                       (assoc 3 (cleanup-op "n1" {:staging-stale? true
                                                  :staged-checkpoint {:id "x"}}))
                       (assoc 4 (cleanup-op "n2" {:cleanup-enabled? false :compact-through nil}))))]
      (is (false? (:valid? r)))
      (is (= {:staging-stale true :staged-checkpoint {:id "x"}}
             (get-in r [:cleanup-problems "n1"])))
      (is (= {:cleanup-disabled true} (get-in r [:cleanup-problems "n2"]))))))

(deftest a-lagging-node-is-judged-against-the-highest-compact-through
  (let [r (check (-> (good-history) vec
                     (assoc 3 (cleanup-op "n1" {:compact-through 18 :purged-through 18}))
                     (assoc 4 (cleanup-op "n2" {:compact-through 12 :purged-through 12}))))]
    (is (false? (:valid? r)))
    (is (= 18 (:compact-through-target r)))
    (is (= {:purged-through 12 :target 18}
           (get-in r [:cleanup-problems "n2" :purged-through-behind])))))

(deftest an-indeterminate-request-asks-nothing-of-its-chain
  (let [indeterminate (chain-value 100 {:request {:id (id 109) :outcome :indeterminate}
                                        :completion nil})
        history       (-> (good-history) vec
                          (conj (cycle-op indeterminate))
                          (assoc 1 (read-op "n1" [3 4 101 102 103 104] {9 2}))
                          (assoc 2 (read-op "n2" [3 4 101 102 103 104] {9 2})))
        r             (check history)]
    (is (true? (:valid? r)) (pr-str r))))

(deftest an-indeterminate-request-that-completed-must-have-purged-its-chain
  (let [indeterminate (chain-value 100 {:request {:id (id 109) :outcome :indeterminate}
                                        :completion nil})
        history       (-> (good-history) vec
                          (conj (cycle-op indeterminate))
                          (assoc 1 (read-op "n1" [3 4 101 102 103 104] {9 2 109 2}))
                          (assoc 2 (read-op "n2" [3 4 101 102 103 104] {9 2 109 2})))
        r             (check history)]
    (is (false? (:valid? r)))
    (is (= [(id 101) (id 102)]
           (get-in r [:per-node-problems "n1" :purged-data-still-present])))))

(deftest an-unacknowledged-member-may-be-present-or-absent
  (let [value   (chain-value 0 {:chain {:root          (id 1)
                                        :root-acked?   true
                                        :attempted     (mapv id [1 2 3 4 5])
                                        :members-acked (mapv id [1 2])
                                        :decoys-acked  (mapv id [3 4])}})
        history [(cycle-op value)
                 (read-op "n1" [3 4 5] {9 2})
                 (read-op "n2" [3 4 5] {9 2})
                 (cleanup-op "n1")
                 (cleanup-op "n2")]]
    (is (true? (:valid? (check history))))))

(deftest unknown-when-nothing-was-exercised
  (testing "no purge request was acknowledged"
    (let [value (chain-value 0 {:request {:id (id 9) :outcome :failed} :completion nil})
          r     (check [(cycle-op value)
                        (read-op "n1" [1 2 3 4] {})
                        (read-op "n2" [1 2 3 4] {})
                        (cleanup-op "n1")
                        (cleanup-op "n2")])]
      (is (= :unknown (:valid? r)))))
  (testing "a node has no final read"
    (let [r (check (remove #(and (= :read (:f %)) (= "n2" (:node (:value %)))) (good-history)))]
      (is (= :unknown (:valid? r)))
      (is (= ["n2"] (:nodes-without-final-read r)))))
  (testing "a node has no cleanup state"
    (let [r (check (remove #(and (= :cleanup (:f %)) (= "n2" (:node (:value %)))) (good-history)))]
      (is (= :unknown (:valid? r)))
      (is (= ["n2"] (:nodes-without-cleanup-state r)))))
  (testing "no node reports a compact_through"
    (let [r (check (-> (good-history) vec (assoc 3 (cleanup-op "n1" {:compact-through nil}))))]
      (is (= :unknown (:valid? r)))
      (is (nil? (:compact-through-target r))))))

(deftest a-violation-wins-over-unknown
  (let [r (check (-> (good-history) vec
                     (assoc 2 (read-op "n2" [1 3 4] {9 2}))
                     pop pop))]
    (is (false? (:valid? r)))))

(deftest cycles-that-never-wrote-a-chain-are-not-counted-but-their-errors-are
  (let [bad (cycle-op {:fault :kill-leader :error "no node reports itself leader"})
        r   (check (cons bad (good-history)))]
    (is (= 1 (:cycles r)))
    (is (= :unknown (:valid? r)))
    (is (= [{:fault :kill-leader :error "no node reports itself leader"}] (:cycle-errors r)))))

(deftest cycle-errors-are-reported
  (let [r (check (cons (cycle-op (chain-value 100 {:error "boom" :request nil :completion nil}))
                       (good-history)))]
    (is (= [{:fault :none :error "boom"}] (:cycle-errors r)))))

(defn history-with-second-cycle
  "The history of `good-history`, plus a second cycle `value` (a chain-value based at 100) that the
  final reads show as purged: its root and member are gone and its decoys are on both nodes."
  [value]
  [(cycle-op (chain-value 0))
   (cycle-op value)
   (read-op "n1" [3 4 103 104] {9 2 109 2})
   (read-op "n2" [3 4 103 104] {9 2 109 2})
   (cleanup-op "n1")
   (cleanup-op "n2" {:compact-through nil})])

(defn check-faults [faults history] (pc/check-purge nodes (vec history) faults))

(deftest a-fault-with-no-acknowledged-cycle-makes-the-result-unknown
  (testing "only the control cycle ran"
    (let [r (check-faults [:none :kill-leader] (good-history))]
      (is (= :unknown (:valid? r)))
      (is (= [:kill-leader] (:faults-not-exercised r)))))
  (testing "the fault ran with an acknowledged request"
    (let [r (check-faults [:none :kill-leader]
                          (history-with-second-cycle (chain-value 100 {:fault :kill-leader})))]
      (is (true? (:valid? r)) (pr-str r))
      (is (= [] (:faults-not-exercised r)))))
  (testing "the fault's request was not acknowledged"
    (let [r (check-faults [:none :kill-leader]
                          (history-with-second-cycle
                           (chain-value 100 {:fault :kill-leader
                                             :request {:id (id 109) :outcome :failed}
                                             :completion nil})))]
      (is (= :unknown (:valid? r)))
      (is (= [:kill-leader] (:faults-not-exercised r)))))
  (testing "without a list of faults, nothing is asked"
    (is (true? (:valid? (check-faults nil (good-history)))))))

(deftest a-lagging-follower-and-a-restart-count-only-with-their-flags
  (testing "the follower cycle did not see the purge complete while the follower was away"
    (let [r (check-faults [:none :lag-follower]
                          (history-with-second-cycle (chain-value 100 {:fault :lag-follower})))]
      (is (= :unknown (:valid? r)))
      (is (= [:lag-follower] (:faults-not-exercised r)))))
  (testing "the follower cycle saw it"
    (let [r (check-faults [:none :lag-follower]
                          (history-with-second-cycle
                           (chain-value 100 {:fault :lag-follower :completed-while-lagging? true})))]
      (is (true? (:valid? r)) (pr-str r))))
  (testing "the restart cycle did not restart the nodes"
    (let [r (check-faults [:none :restart-all]
                          (history-with-second-cycle (chain-value 100 {:fault :restart-all})))]
      (is (= :unknown (:valid? r)))
      (is (= [:restart-all] (:faults-not-exercised r)))))
  (testing "the restart cycle restarted them"
    (let [r (check-faults [:none :restart-all]
                          (history-with-second-cycle
                           (chain-value 100 {:fault :restart-all :restarted-all? true})))]
      (is (true? (:valid? r)) (pr-str r)))))

(deftest a-cycle-with-an-error-makes-the-result-unknown
  (let [r (check (history-with-second-cycle (chain-value 100 {:fault :kill-leader :error "boom"})))]
    (is (= :unknown (:valid? r)))
    (is (= [{:fault :kill-leader :error "boom"}] (:cycle-errors r)))))
