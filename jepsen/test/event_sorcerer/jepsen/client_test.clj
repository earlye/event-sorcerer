(ns event-sorcerer.jepsen.client-test
  "Tests of the request headers that event-sorcerer.jepsen.client sends. The server rejects a wrong
  header set, and a rejected write shows up as :fail, so a mistake here would not fail loudly."
  (:require [cheshire.core]
            [clojure.test :refer [deftest is testing]]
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

(deftest an-event-of-a-given-kind-carries-its-links-and-no-ttl
  (let [h (client/publish-headers {:topic "jepsen-chain" :id "c1" :kind "jepsen.chained"
                                   :links {"logical" "root-id"}})]
    (is (= "jepsen.chained" (get h "es-event-kind")))
    (is (= "null" (get h "es-ttl")))
    (is (= "text/plain" (get h "content-type")))
    (is (= {"logical" "root-id"} (cheshire.core/parse-string (get h "es-links")))))
  (is (not (contains? (client/publish-headers {:topic "jepsen-chain" :id "c2" :kind "jepsen.chained"})
                      "es-links"))))

(deftest a-purge-request-is-json-in-the-reserved-topic-and-has-no-links
  (let [h (client/publish-headers {:topic "es.evict" :id "e1" :kind "events.evict_immediately"
                                   :content-type "application/json"})]
    (is (= "events.evict_immediately" (get h "es-event-kind")))
    (is (= "es.evict" (get h "es-topic")))
    (is (= "application/json" (get h "content-type")))
    (is (not (contains? h "es-links")))))

(deftest parse-completions-reads-only-completion-events
  (let [body (str "--b\r\n"
                  "es-id: 00000000-0000-0000-0000-000000000001\r\n"
                  "es-event-kind: events.evict_immediately\r\n\r\n"
                  "{\"start_of_chain\":\"r\",\"events_caused_via_link\":\"logical\"}\r\n"
                  "--b\r\n"
                  "es-id: 00000000-0000-0000-0000-000000000002\r\n"
                  "es-event-kind: events.evict_progress\r\n\r\n"
                  "{\"request\":\"aaaaaaaa-0000-0000-0000-000000000001\",\"deleted\":2}\r\n"
                  "--b\r\n"
                  "es-id: 00000000-0000-0000-0000-000000000003\r\n"
                  "es-event-kind: events.evict_completed\r\n\r\n"
                  "{\"request\":\"aaaaaaaa-0000-0000-0000-000000000001\",\"deleted\":5}\r\n"
                  "--b\r\n"
                  "es-id: 00000000-0000-0000-0000-000000000004\r\n"
                  "es-event-kind: events.evict_completed\r\n\r\n"
                  "{\"request\":\"bbbbbbbb-0000-0000-0000-000000000002\",\"deleted\":0}\r\n"
                  "--b--\r\n")]
    (is (= {"aaaaaaaa-0000-0000-0000-000000000001" 5
            "bbbbbbbb-0000-0000-0000-000000000002" 0}
           (client/parse-completions body)))
    (is (= {} (client/parse-completions "")))))

(deftest summarize-cleanup-says-when-a-node-has-settled
  (let [settled {:purged_through 20 :compact_through 18 :staged_checkpoint nil
                 :staging_stale false :cleanup_enabled true}]
    (is (true? (:settled? (client/summarize-cleanup settled))))
    (is (= {:purged-through 20 :compact-through 18 :staged-checkpoint nil
            :staging-stale? false :cleanup-enabled? true :settled? true}
           (client/summarize-cleanup settled)))
    (testing "a node that has applied no completion settles once it has purged anything"
      (is (true? (:settled? (client/summarize-cleanup (assoc settled :compact_through nil)))))
      (is (false? (:settled? (client/summarize-cleanup
                              (assoc settled :compact_through nil :purged_through nil))))))
    (testing "a log purged short of the last completion, staging, and a stopped loop are not settled"
      (is (false? (:settled? (client/summarize-cleanup (assoc settled :purged_through 17)))))
      (is (false? (:settled? (client/summarize-cleanup (assoc settled :staging_stale true)))))
      (is (false? (:settled? (client/summarize-cleanup
                              (assoc settled :staged_checkpoint {:id "x"})))))
      (is (false? (:settled? (client/summarize-cleanup (assoc settled :cleanup_enabled false))))))))
