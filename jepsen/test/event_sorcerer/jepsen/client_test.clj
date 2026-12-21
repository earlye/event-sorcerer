(ns event-sorcerer.jepsen.client-test
  "Tests of the request headers that event-sorcerer.jepsen.client sends. The server rejects a wrong
  header set, and a rejected write shows up as :fail, so a mistake here would not fail loudly."
  (:require [clojure.test :refer [deftest is]]
            [event-sorcerer.jepsen.client :as client]))

(deftest a-required-row-carries-its-mode-and-no-ttl
  (let [h (client/publish-headers {:topic "jepsen_rows" :id "r1" :mode :required})]
    (is (= "required" (get h "es-consensus")))
    (is (= "1" (get h "es-source-index")))
    (is (= "projection-entry.upserted" (get h "es-event-kind")))
    (is (not (contains? h "es-ttl")))))

(deftest a-bypassed-row-carries-its-mode-and-no-ttl
  (let [h (client/publish-headers {:topic "jepsen_rows" :id "r2" :mode :bypass})]
    (is (= "bypass" (get h "es-consensus")))
    (is (= "1" (get h "es-source-index")))
    (is (not (contains? h "es-ttl")))))

(deftest a-topic-write-has-no-consensus-or-source-index
  (let [h (client/publish-headers {:topic "jepsen-a" :id "t1"})]
    (is (= "jepsen.appended" (get h "es-event-kind")))
    (is (= "jepsen-a" (get h "es-topic")))
    (is (not (contains? h "es-consensus")))
    (is (not (contains? h "es-source-index")))))
