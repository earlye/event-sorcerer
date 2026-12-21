(ns event-sorcerer.jepsen.client-test
  "Tests of the request headers that event-sorcerer.jepsen.client sends. The server rejects a wrong
  header set, and a rejected write shows up as :fail, so a mistake here would not fail loudly."
  (:require [cheshire.core]
            [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.client :as client]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]))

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
      (is (false? (:settled? (client/summarize-cleanup (assoc settled :cleanup_enabled false))))))
    (testing "an explicit target replaces the node's own compact_through"
      (is (false? (:settled? (client/summarize-cleanup (assoc settled :compact_through nil) 21))))
      (is (true? (:settled? (client/summarize-cleanup (assoc settled :compact_through 25) 20)))))))

(def settled-state
  {:purged_through 20 :compact_through 18 :staged_checkpoint nil
   :staging_stale false :cleanup_enabled true})

(defn scripted-cleanup
  "A stand-in for es-db/eviction-cleanup. `script` maps a node to the answers that it gives, one per
  call. The last answer repeats. An answer of nil is a node that does not respond."
  [script]
  (let [asked (atom {})]
    (fn [node]
      (let [n       (get @asked node 0)
            answers (get script node)]
        (swap! asked update node (fnil inc 0))
        (nth answers (min n (dec (count answers))))))))

(defn run-cleanup
  "Runs `cleanup!` for n1, with n2 as the other node, against `script`, with no real waiting.
  Returns {:result the operation, :sleeps how many times it waited}."
  [script]
  (let [sleeps (atom 0)]
    (with-redefs [es-db/eviction-cleanup (scripted-cleanup script)
                  config/sleep!          (fn [_] (swap! sleeps inc))]
      (let [result (client/cleanup! {:f :cleanup} "n1" ["n1" "n2"])]
        {:result result :sleeps @sleeps}))))

(deftest cleanup-waits-until-the-node-has-settled
  (let [{:keys [result sleeps]} (run-cleanup {"n1" [(assoc settled-state :purged_through 17)
                                                    settled-state]
                                              "n2" [settled-state]})]
    (is (= :ok (:type result)))
    (is (true? (get-in result [:value :settled?])))
    (is (= 2 (get-in result [:value :tries])))
    (is (= "n1" (get-in result [:value :node])))
    (is (= 1 sleeps))))

(deftest cleanup-settles-against-the-highest-compact-through-of-the-nodes
  (testing "a node that reports no compact_through of its own is not settled at a stale index"
    (let [behind  (assoc settled-state :purged_through 15 :compact_through nil)
          caught  (assoc settled-state :purged_through 20 :compact_through nil)
          {:keys [result sleeps]} (run-cleanup {"n1" [behind caught]
                                                "n2" [settled-state]})]
      (is (true? (get-in result [:value :settled?])))
      (is (= 2 (get-in result [:value :tries])))
      (is (= 1 sleeps)))))

(deftest cleanup-fails-when-the-node-never-answers
  (let [{:keys [result sleeps]} (run-cleanup {"n1" [nil] "n2" [nil]})]
    (is (= :fail (:type result)))
    (is (= :no-eviction-cleanup (:error result)))
    (is (= 30 sleeps))))

(deftest cleanup-reports-the-last-state-it-saw-when-the-node-stops-answering
  (let [behind (assoc settled-state :purged_through 17)
        {:keys [result]} (run-cleanup {"n1" [behind nil] "n2" [settled-state]})
        v      (:value result)]
    (is (= :ok (:type result)))
    (is (false? (:settled? v)))
    (is (= 17 (:purged-through v)))
    (is (= "n1" (:node v)))
    (is (= 31 (:tries v)))))

(deftest read-returns-the-purge-completions-only-for-the-chain-purge-scenario
  (let [fetched (atom 0)]
    (with-redefs [client/read-topic        (fn [& _] {:ids ["a"] :lengths [1]})
                  client/fetch-completions (fn [_ _] (swap! fetched inc) {"req" 3})]
      (testing "with chain-purge? it reads the chain topic and es.evict"
        (let [r (client/read! {:f :read} "n1" true)]
          (is (= :ok (:type r)))
          (is (= {"req" 3} (get-in r [:value :evict-completions])))
          (is (contains? (get-in r [:value :topics]) config/chain-topic))
          (is (= 1 @fetched))))
      (testing "without it, or with the two-argument form, it reads neither"
        (reset! fetched 0)
        (doseq [r [(client/read! {:f :read} "n1" false) (client/read! {:f :read} "n1")]]
          (is (= :ok (:type r)))
          (is (not (contains? (:value r) :evict-completions)))
          (is (not (contains? (:topics (:value r)) config/chain-topic))))
        (is (zero? @fetched))))))
