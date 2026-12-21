(ns event-sorcerer.jepsen.core-test
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.core :as core]
            [event-sorcerer.jepsen.db :as db]))

(deftest parse-faults-test
  (is (= #{:partition :kill :bridge} (core/parse-faults "partition,kill,bridge")))
  (is (= #{:partition :kill} (core/parse-faults " partition , kill ,,")))
  (is (= #{} (core/parse-faults ""))))

(def opts
  {:faults #{:partition :kill} :nemesis-interval 8 :rate 20 :time-limit 60 :settle-time 1})

(deftest membership-layout-test
  (testing "membership mode needs five nodes"
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/es-test (assoc opts :membership true :node-count 3)))))
  (testing "membership mode has three voters and two spares outside every --group list"
    (let [t (core/es-test (assoc opts :membership true :node-count 5))]
      (is (:membership? t))
      (is (= ["n1" "n2" "n3"] (:voters t)))
      (is (= ["n4" "n5"] (:spares t)))
      (is (= ["n2" "n3"] (:peers (db/node-flags t "n1"))))
      (is (= ["n1" "n2" "n3"] (:peers (db/node-flags t "n4"))))))
  (testing "without --membership every node is a voter"
    (let [t (core/es-test (assoc opts :node-count 5))]
      (is (not (:membership? t)))
      (is (= [] (:spares t)))
      (is (= ["n2" "n3" "n4" "n5"] (:peers (db/node-flags t "n1")))))))

(deftest chain-purge-scenario-test
  (let [purge-opts (assoc opts :scenario "chain-purge" :node-count 3 :chain-length 5)]
    (testing "it quickens the purge loop and shrinks the chunks, and marks the test"
      (let [t (core/es-test purge-opts)]
        (is (:chain-purge? t))
        (is (= "event-sorcerer-chain-purge" (:name t)))
        (is (= "PT0.5S" (:evict-interval t)))
        (is (= 4 (:evict-chunk-events t)))
        (is (some #{"--evict-chunk-events"} (db/flags t "n1")))))
    (testing "an explicit setting wins"
      (let [t (core/es-test (assoc purge-opts :evict-interval "PT2S" :evict-chunk-events 9))]
        (is (= "PT2S" (:evict-interval t)))
        (is (= 9 (:evict-chunk-events t)))))
    (testing "the other scenarios leave the server's purge settings alone"
      (let [t (core/es-test (assoc opts :node-count 3))]
        (is (not (:chain-purge? t)))
        (is (not-any? #{"--evict-interval"} (db/flags t "n1")))))
    (testing "it needs at least one fault that it supports"
      (is (thrown? clojure.lang.ExceptionInfo
                   (core/es-test (assoc purge-opts :faults #{:clock}))))
      (is (:chain-purge? (core/es-test (assoc purge-opts :faults #{:pause})))))
    (testing "it does not combine with --membership"
      (is (thrown? clojure.lang.ExceptionInfo
                   (core/es-test (assoc purge-opts :membership true :node-count 5)))))))
