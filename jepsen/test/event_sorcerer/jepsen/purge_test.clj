(ns event-sorcerer.jepsen.purge-test
  "Tests of the chain that event-sorcerer.jepsen.purge writes and of the request that it publishes,
  with the client's write path replaced by a fake. Run them with `lein test` in jepsen/."
  (:require [cheshire.core :as json]
            [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.client :as client]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.purge :as purge]))

(deftest cycle-faults-follow-the-faults-option
  (is (= [:none :kill-leader :pause-leader :partition-leader :lag-follower :restart-all]
         (purge/cycle-faults #{:partition :kill :pause :clock})))
  (is (= [:none :kill-leader :restart-all] (purge/cycle-faults #{:kill})))
  (is (= [:none :pause-leader :lag-follower] (purge/cycle-faults [:pause :bridge])))
  (is (= [:none] (purge/cycle-faults #{:clock}))))

(defn fake-write
  "A stand-in for client/write! that records each published value in `calls` and completes it as
  `(type-of n value)`, where n counts from 0."
  [calls type-of]
  (fn [_test op _node]
    (let [n (count @calls)]
      (swap! calls conj (:value op))
      (assoc op :type (type-of n (:value op))))))

(deftest a-chain-links-each-member-to-an-acknowledged-event
  (let [calls (atom [])]
    (with-redefs [client/write! (fake-write calls (fn [_ _] :ok))]
      (let [chain (purge/build-chain! {} "n1" 6)
            [root & more] @calls
            members (take 6 more)
            decoys  (drop 6 more)
            known   (atom #{(:id root)})]
        (is (:root-acked? chain))
        (is (= (:id root) (:root chain)))
        (is (= 10 (count @calls)))
        (is (= 10 (count (:attempted chain))))
        (is (= 7 (count (:members-acked chain))))
        (is (= 3 (count (:decoys-acked chain))))
        (is (every? #(= config/chain-topic (:topic %)) @calls))
        (is (every? #(= purge/chain-kind (:kind %)) @calls))
        (is (nil? (:links root)))
        (testing "every member links under the chain's key to a member written before it"
          (doseq [m members]
            (is (contains? @known (get (:links m) config/chain-link)) (pr-str m))
            (swap! known conj (:id m))))
        (testing "the decoys link where a purge must not follow"
          (let [[plain audit under] decoys]
            (is (nil? (:links plain)))
            (is (= {config/decoy-link (:id root)} (:links audit)))
            (is (= {config/chain-link (:id plain)} (:links under)))))))))

(deftest an-unacknowledged-write-is-never-a-link-target
  (let [calls  (atom [])
        failed (atom #{})]
    (with-redefs [client/write! (fake-write calls
                                            (fn [n value]
                                              (if (and (pos? n) (odd? n))
                                                (do (swap! failed conj (:id value)) :info)
                                                :ok)))]
      (let [chain (purge/build-chain! {} "n1" 8)]
        (is (:root-acked? chain))
        (is (seq @failed))
        (is (empty? (filter @failed (:members-acked chain))))
        (is (empty? (filter @failed (:decoys-acked chain))))
        (is (every? (set (:attempted chain)) (:members-acked chain)))
        (is (empty? (for [v @calls
                          :let [target (get (:links v) config/chain-link)]
                          :when (and target (@failed target))]
                      v)))))))

(deftest a-chain-whose-root-was-not-acknowledged-writes-nothing-else
  (let [calls (atom [])]
    (with-redefs [client/write! (fake-write calls (fn [_ _] :fail))]
      (let [chain (purge/build-chain! {} "n1" 6)]
        (is (false? (:root-acked? chain)))
        (is (= 1 (count @calls)))
        (is (= [(:root chain)] (:attempted chain)))
        (is (empty? (:members-acked chain)))))))

(deftest a-decoy-under-a-failed-plain-decoy-is-not-written
  (let [calls (atom [])]
    ;; Only the plain decoy has no links among the writes after the root.
    (with-redefs [client/write! (fake-write calls
                                            (fn [n value]
                                              (if (and (pos? n) (nil? (:links value))) :fail :ok)))]
      (let [chain (purge/build-chain! {} "n1" 2)]
        (is (= 5 (count @calls)) "the root, two members, the plain decoy and the audit decoy")
        (is (= 5 (count (:attempted chain))))
        (is (= 1 (count (:decoys-acked chain))) "only the audit decoy was acknowledged")))))

(deftest the-purge-request-names-the-root-and-the-chain-key
  (doseq [[type outcome] [[:ok :acked] [:info :indeterminate] [:fail :failed]]]
    (let [calls (atom [])]
      (with-redefs [client/write! (fake-write calls (fn [_ _] type))]
        (let [request (purge/request-purge! {} "n1" "root-id")
              value   (first @calls)]
          (is (= outcome (:outcome request)))
          (is (= (:id value) (:id request)))
          (is (= config/evict-topic (:topic value)))
          (is (= "events.evict_immediately" (:kind value)))
          (is (= "application/json" (:content-type value)))
          (is (= {"start_of_chain" "root-id" "events_caused_via_link" config/chain-link}
                 (json/parse-string (:body value)))))))))
