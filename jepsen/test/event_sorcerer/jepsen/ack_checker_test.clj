(ns event-sorcerer.jepsen.ack-checker-test
  "Tests of the ack and consumer-position checks in event-sorcerer.jepsen.checker, on hand-built
  histories. Run them with `lein test` in jepsen/."
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.checker :as checker]))

(def nodes ["n1" "n2"])
(def sec (* 1000 1000 1000))
(def c1 "c0a5e000-0000-4000-8000-000000000001")
(def c2 "c0a5e000-0000-4000-8000-000000000002")

(defn ack-id [n] (format "00000000-0000-0000-0000-%012d" n))

(defn ack-op
  "An ack numbered `n` for `consumer`, of `type` (:ok, :fail or :info), at test time `t`
  seconds."
  [n consumer type t]
  {:type type :f :ack :process 0 :time (* t sec)
   :value {:id (ack-id n) :acks "x" :consumer consumer :topic "t"}})

(defn final-positions
  "A final :positions read of `node`: the numbers of the acks in es.acks, and the consumers' rows."
  [node ack-ns consumers]
  {:type :ok :f :positions :process 0
   :value {:node node :final? true :acks (mapv ack-id ack-ns) :consumers consumers
           :started-ms 1000 :finished-ms 1001}})

(defn poll
  "A quick :positions read of `node` that took place from `started` to `finished` ms."
  [node consumers started finished & {:keys [target?] :or {target? true}}]
  {:type :ok :f :positions :process 0
   :value {:node node :target? target? :consumers consumers
           :started-ms started :finished-ms finished}})

(defn nemesis-op [f t] {:type :info :process :nemesis :f f :time (* t sec)})

(def nemesis-ops [(nemesis-op :resume-follower 10) (nemesis-op :resume-follower 10)
                  (nemesis-op :heal-interrupt 20) (nemesis-op :heal-interrupt 20)])

(def transfer
  "The nemesis operations of a transfer, and one quick read of the catching-up node that holds no
  rows, so that it can never be a regression."
  (conj nemesis-ops (poll "n1" {} 50 51)))

(def agreed {c1 [5 0]})

(defn good-history []
  (into transfer
        [(ack-op 1 c1 :ok 12)
         (final-positions "n1" [1] agreed)
         (final-positions "n2" [1] agreed)]))

(defn- check [history] (checker/check-acks nodes history))

(deftest passes-when-every-node-agrees-and-an-ack-came-during-the-transfer
  (let [out (check (good-history))]
    (is (true? (:valid? out)))
    (is (= 1 (:acks-during-transfer out)))))

(deftest an-ack-missing-from-one-node-is-lost
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (final-positions "n1" [1] agreed)
                                   (final-positions "n2" [] agreed)]))]
    (is (false? (:valid? out)))
    (is (= {"n2" [(ack-id 1)]} (:lost-acks out)))))

(deftest an-indeterminate-ack-may-be-absent
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (ack-op 2 c1 :info 13)
                                   (final-positions "n1" [1] agreed)
                                   (final-positions "n2" [1] agreed)]))]
    (is (true? (:valid? out)))))

(deftest an-ack-listed-twice-was-applied-twice
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (final-positions "n1" [1 1] agreed)
                                   (final-positions "n2" [1 1] agreed)]))]
    (is (false? (:valid? out)))
    (is (= {"n1" [(ack-id 1)] "n2" [(ack-id 1)]} (:duplicated-acks out)))))

(deftest an-ack-that-no-client-sent-is-unexpected
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (final-positions "n1" [1 9] agreed)
                                   (final-positions "n2" [1 9] agreed)]))]
    (is (false? (:valid? out)))
    (is (= [(ack-id 9)] (get-in out [:unexpected-acks "n1"])))))

(deftest nodes-must-list-the-same-acks-in-the-same-order
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (ack-op 2 c1 :ok 13)
                                   (final-positions "n1" [1 2] agreed)
                                   (final-positions "n2" [2 1] agreed)]))]
    (is (false? (:valid? out)))
    (is (contains? (:acks-differ-from-first-node out) "n2"))))

(deftest a-consumer-with-an-acknowledged-ack-needs-a-row-on-every-node
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (final-positions "n1" [1] agreed)
                                   (final-positions "n2" [1] {})]))]
    (is (false? (:valid? out)))
    (is (= {"n2" [c1]} (:consumers-without-a-row out)))))

(deftest positions-must-be-equal-on-every-node
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (final-positions "n1" [1] {c1 [5 0]})
                                   (final-positions "n2" [1] {c1 [4 0]})]))]
    (is (false? (:valid? out)))
    (is (= [{:consumer c1 :here [4 0] :first-node [5 0]}]
           (get-in out [:positions-differ-from-first-node "n2"])))))

(deftest a-row-for-a-consumer-that-never-acked-is-unexpected
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12)
                                   (final-positions "n1" [1] {c1 [5 0] c2 [1 0]})
                                   (final-positions "n2" [1] {c1 [5 0] c2 [1 0]})]))]
    (is (false? (:valid? out)))
    (is (= [c2] (get-in out [:unexpected-consumers "n1"])))))

(deftest a-position-that-went-back-is-a-regression
  (let [out (check (into (good-history) [(poll "n2" {c1 [9 0]} 100 101)]))]
    (is (false? (:valid? out)))
    (is (= [{:node "n2" :consumer c1 :earlier [9 0] :later [5 0]}]
           (:position-regressions out)))))

(deftest a-row-that-vanished-is-a-regression
  (let [out (check (into (good-history) [(poll "n2" {c1 [5 0]} 100 101)
                                         (poll "n2" {} 200 201)]))]
    (is (false? (:valid? out)))))

(deftest reads-that-overlap-are-not-ordered
  (testing "the second read started before the first finished"
    (is (empty? (checker/position-regressions
                 [{:node "n2" :consumers {c1 [9 0]} :started-ms 100 :finished-ms 150}
                  {:node "n2" :consumers {c1 [5 0]} :started-ms 120 :finished-ms 160}]))))
  (testing "reads of different nodes are never compared"
    (is (empty? (checker/position-regressions
                 [{:node "n1" :consumers {c1 [9 0]} :started-ms 100 :finished-ms 110}
                  {:node "n2" :consumers {c1 [5 0]} :started-ms 200 :finished-ms 210}])))))

(deftest a-quick-read-before-the-node-was-named-as-catching-up-is-ignored
  (let [out (check (into (good-history)
                         [(poll "n2" {c1 [99 0]} 100 101 :target? false)]))]
    (is (true? (:valid? out)))))

(deftest is-unknown-without-a-final-read-from-every-node
  (let [out (check (into transfer [(ack-op 1 c1 :ok 12) (final-positions "n1" [1] agreed)]))]
    (is (= :unknown (:valid? out)))
    (is (= ["n2"] (:nodes-without-final-read out)))))

(deftest is-unknown-without-an-acknowledged-ack
  (is (= :unknown (:valid? (check (into transfer [(final-positions "n1" [] {})
                                                  (final-positions "n2" [] {})]))))))

(deftest is-unknown-when-no-ack-was-written-during-the-transfer
  (testing "the only ack came long before the transfer"
    (is (= :unknown (:valid? (check (into transfer [(ack-op 1 c1 :ok 1)
                                                    (final-positions "n1" [1] agreed)
                                                    (final-positions "n2" [1] agreed)]))))))
  (testing "the only ack came after the grace period"
    (is (= :unknown (:valid? (check (into transfer [(ack-op 1 c1 :ok 40)
                                                    (final-positions "n1" [1] agreed)
                                                    (final-positions "n2" [1] agreed)]))))))
  (testing "no catch-up operation at all"
    (is (= :unknown (:valid? (check [(ack-op 1 c1 :ok 12)
                                     (final-positions "n1" [1] agreed)
                                     (final-positions "n2" [1] agreed)]))))))

(deftest a-failed-ack-without-a-value-and-a-failed-final-read-are-ignored
  (let [out (check (into (good-history)
                         [{:type :fail :f :ack :process 0 :time (* 11 sec) :error :no-target}
                          {:type :fail :f :positions :process 0 :error "timeout"
                           :value nil}]))]
    (is (true? (:valid? out)))
    (is (= 1 (:acks-attempted out)))))

(deftest is-unknown-when-no-quick-read-from-the-catching-up-node-succeeded
  (let [out (check (into nemesis-ops [(ack-op 1 c1 :ok 12)
                                      (final-positions "n1" [1] agreed)
                                      (final-positions "n2" [1] agreed)]))]
    (is (= :unknown (:valid? out)))
    (is (zero? (:position-reads-from-target out)))))

(deftest transfer-window-runs-from-the-first-start-to-the-grace-period-after-the-last-end
  (testing "a wipe alone"
    (is (= [(* 10 sec) (+ (* 10 sec) checker/transfer-grace-ns)]
           (checker/transfer-window [(nemesis-op :wipe-rejoin 10)]))))
  (testing "a lagging follower"
    (is (= [(* 10 sec) (+ (* 20 sec) checker/transfer-grace-ns)]
           (checker/transfer-window nemesis-ops))))
  (testing "no nemesis operations"
    (is (nil? (checker/transfer-window [(ack-op 1 c1 :ok 12)]))))
  (testing "a nemesis operation without a time"
    (is (nil? (checker/transfer-window [{:process :nemesis :f :resume-follower}])))))

(deftest an-ack-at-either-edge-of-the-window-counts
  (let [edge (fn [t] (:acks-during-transfer
                      (check (into transfer [(ack-op 1 c1 :ok t)
                                             (final-positions "n1" [1] agreed)
                                             (final-positions "n2" [1] agreed)]))))]
    (is (= 1 (edge 10)))
    (is (= 1 (edge 35)))
    (is (= 0 (edge 36)))))

(deftest with-ack-checks-combines-verdicts
  (let [history (good-history)]
    (is (true? (:valid? (checker/with-ack-checks {:valid? true} history nodes))))
    (is (false? (:valid? (checker/with-ack-checks {:valid? false} history nodes))))
    (is (= :unknown (:valid? (checker/with-ack-checks {:valid? :unknown} history nodes))))
    (is (false? (:valid? (checker/with-ack-checks
                           {:valid? :unknown}
                           (into transfer [(ack-op 1 c1 :ok 12)
                                           (final-positions "n1" [1 1] agreed)
                                           (final-positions "n2" [1 1] agreed)])
                           nodes))))))
