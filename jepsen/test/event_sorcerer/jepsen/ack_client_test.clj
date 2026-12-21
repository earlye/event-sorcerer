(ns event-sorcerer.jepsen.ack-client-test
  "Tests of the ack request and of the es.consumers parser in event-sorcerer.jepsen.client. The
  server rejects a wrong header set, and a rejected ack shows up as :fail, so a mistake here would
  not fail loudly."
  (:require [clojure.test :refer [deftest is]]
            [event-sorcerer.jepsen.client :as client]
            [event-sorcerer.jepsen.config :as config]))

(def consumer "c0a5e000-0000-4000-8000-000000000001")
(def acked "00000000-0000-0000-0000-000000000007")
(def ack-id "00000000-0000-0000-0000-000000000008")

(deftest an-ack-goes-to-es-acks-and-names-its-consumer-and-the-acked-event
  (let [h (client/publish-headers {:topic "jepsen-a" :id ack-id :acks acked :consumer consumer})]
    (is (= "ack" (get h "es-event-kind")))
    (is (= "es.acks" (get h "es-topic")))
    (is (= consumer (get h "es-consumer")))
    (is (= (str "{\"acks\":\"" acked "\"}") (get h "es-links")))
    (is (= "null" (get h "es-ttl")))
    (is (= ack-id (get h "es-id")))))

(deftest each-topic-has-its-own-consumer-uuid
  (is (= (set config/topics) (set (keys config/consumer-ids))))
  (is (= (count config/topics) (count (set (vals config/consumer-ids)))))
  (is (every? #(re-matches #"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}" %)
              (vals config/consumer-ids))))

(def two-rows
  (str "--b\r\n"
       "es-id: C0A5E000-0000-4000-8000-000000000001\r\n"
       "es-topic: es.consumers\r\n"
       "es-event-kind: projection-entry.upserted\r\n"
       "es-source-index: 12\r\n"
       "\r\n"
       "{\"index\":9,\"part\":0}\r\n"
       "--b\r\n"
       "es-id: c0a5e000-0000-4000-8000-000000000002\r\n"
       "es-topic: es.consumers\r\n"
       "\r\n"
       "{\"index\":15,\"part\":1}\r\n"
       "--b--\r\n"))

(deftest parse-positions-pairs-each-row-with-its-position-and-lowercases-the-id
  (is (= {"c0a5e000-0000-4000-8000-000000000001" [9 0]
          "c0a5e000-0000-4000-8000-000000000002" [15 1]}
         (client/parse-positions two-rows))))

(deftest parse-positions-of-an-empty-bundle-is-empty
  (is (= {} (client/parse-positions "--b--\r\n"))))

(deftest parse-positions-throws-when-ids-and-positions-do-not-pair-up
  (is (thrown? clojure.lang.ExceptionInfo
               (client/parse-positions
                "es-id: c0a5e000-0000-4000-8000-000000000001\r\n\r\nnot a position\r\n"))))
