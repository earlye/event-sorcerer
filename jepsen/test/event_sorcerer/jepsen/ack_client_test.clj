(ns event-sorcerer.jepsen.ack-client-test
  "Tests of the ack request and of the es.consumers parser in event-sorcerer.jepsen.client. The
  server rejects a wrong header set, and a rejected ack shows up as :fail, so a mistake here would
  not fail loudly."
  (:require [clojure.test :refer [deftest is]]
            [event-sorcerer.jepsen.client :as client]
            [event-sorcerer.jepsen.config :as config]))

(def consumer "c0a5e000-0000-4000-8000-000000000001")

(defn- with-ack-targets [targets f]
  (let [saved @config/ack-targets]
    (try (reset! config/ack-targets targets) (f)
         (finally (reset! config/ack-targets saved)))))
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

(deftest a-value-with-a-mode-is-a-row-even-if-it-names-a-consumer
  (let [h (client/publish-headers {:topic "p" :id ack-id :mode :bypass :consumer consumer})]
    (is (= "projection-entry.upserted" (get h "es-event-kind")))
    (is (= "bypass" (get h "es-consensus")))))

(deftest any-other-value-is-an-appended-event
  (is (= "jepsen.appended"
         (get (client/publish-headers {:topic "jepsen-a" :id ack-id :ttl nil}) "es-event-kind"))))

(deftest note-ackable-remembers-only-acknowledged-writes-without-a-ttl-or-a-size
  (let [note (fn [op done] (with-ack-targets [] (fn [] (client/note-ackable! op done)
                                                  @config/ack-targets)))
        w    {:f :write}
        v    {:topic "jepsen-a" :id acked}]
    (is (= [{:topic "jepsen-a" :id acked}] (note w {:type :ok :value v})))
    (is (= [] (note w {:type :ok :value (assoc v :ttl "PT20S")})))
    (is (= [] (note w {:type :ok :value (assoc v :size 100000)})))
    (is (= [] (note w {:type :info :value v})))
    (is (= [] (note {:f :write-row} {:type :ok :value v})))))

(deftest ack-fills-in-the-value-for-the-consumer-of-the-acked-topic
  (let [topic (first config/topics)
        out   (with-ack-targets [{:topic topic :id acked}]
                (fn [] (with-redefs [client/write! (fn [_ op _] op)]
                         (client/ack! {} {:f :ack} "n1"))))]
    (is (= topic (get-in out [:value :topic])))
    (is (= acked (get-in out [:value :acks])))
    (is (= (config/consumer-ids topic) (get-in out [:value :consumer])))
    (is (some? (get-in out [:value :id])))))

(deftest ack-with-nothing-to-ack-fails-without-writing
  (let [out (with-ack-targets []
              (fn [] (with-redefs [client/write! (fn [& _] (throw (ex-info "no write" {})))]
                       (client/ack! {} {:f :ack} "n1"))))]
    (is (= :fail (:type out)))
    (is (= :no-target (:error out)))))

(deftest ack-of-a-topic-without-a-consumer-fails-without-writing
  (let [out (with-ack-targets [{:topic "not-a-topic" :id acked}]
              (fn [] (with-redefs [client/write! (fn [& _] (throw (ex-info "no write" {})))]
                       (client/ack! {} {:f :ack} "n1"))))]
    (is (= :no-consumer (:error out)))))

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
