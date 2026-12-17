(ns event-sorcerer.jepsen.nemesis-test
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.nemesis :as nemesis]
            [jepsen.db :as db]))

(def five {:nodes ["n1" "n2" "n3" "n4" "n5"]})

(defn leader-db
  "A database whose only primary is `leader`."
  [leader]
  (reify db/Primary
    (primaries [_ _test] [leader])))

(defn symmetric?
  "True when a node drops traffic from another exactly when the other drops it from the first."
  [g]
  (every? (fn [[a drops]]
            (every? #(contains? (get g % #{}) a) drops))
          g))

(defn drop-counts [g]
  (vec (sort (map count (vals g)))))

(deftest two-three-test
  (let [g (nemesis/grudge nil five :two-three)]
    (is (symmetric? g))
    (is (= [2 2 2 3 3] (drop-counts g)))))

(deftest ring-test
  (let [g (nemesis/grudge nil five :ring)]
    (testing "every node still reaches a majority, itself included"
      (is (= 5 (count g)))
      (is (every? #(<= (count %) 2) (vals g))))))

(deftest bridge-test
  (let [g (nemesis/grudge nil five :bridge)]
    (is (symmetric? g))
    (testing "one node reaches every other node, so it drops nothing"
      (is (= 4 (count g)))
      (is (= 1 (count (remove (set (keys g)) (:nodes five))))))))

(deftest isolate-leader-test
  (let [g (nemesis/grudge (leader-db "n3") five :isolate-leader)]
    (is (symmetric? g))
    (is (= #{"n1" "n2" "n4" "n5"} (get g "n3")))
    (is (= #{"n3"} (get g "n1")))))

(deftest isolate-leader-follower-test
  (let [g (nemesis/grudge (leader-db "n3") five :isolate-leader-follower)]
    (is (symmetric? g))
    (is (= [2 2 2 3 3] (drop-counts g)))
    (testing "the leader is cut off from the three nodes that are not its follower"
      (is (= 3 (count (get g "n3")))))))
