(ns event-sorcerer.jepsen.db-test
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.db :as db]
            [jepsen.db :as jdb]))

(def nodes ["n1" "n2" "n3" "n4" "n5"])

(defn test-map [voters]
  {:nodes nodes :node-flags (atom (db/initial-flags nodes voters))})

(defn group-flag
  "The value of --group in `flags`."
  [flags]
  (second (drop-while #(not= "--group" %) flags)))

(deftest initial-flags-test
  (testing "voters list the other voters and a spare lists every voter"
    (let [f (db/initial-flags nodes ["n1" "n2" "n3"])]
      (is (= ["n2" "n3"] (:peers (f "n1"))))
      (is (= ["n1" "n2" "n3"] (:peers (f "n4"))))
      (is (= ["n1" "n2" "n3"] (:peers (f "n5"))))))
  (testing "only n1 bootstraps, and no node starts held"
    (let [f (db/initial-flags nodes nodes)]
      (is (= ["n1"] (map key (filter (comp :bootstrap? val) f))))
      (is (not-any? :hold? (vals f))))))

(deftest flags-test
  (let [t (test-map ["n1" "n2" "n3"])]
    (testing "a spare is in no other node's --group list and has no --bootstrap-group"
      (is (not-any? #(re-find #"n4|n5" %) (map #(group-flag (db/flags t %)) ["n1" "n2" "n3"])))
      (is (not (some #{"--bootstrap-group"} (db/flags t "n4")))))
    (testing "n1 bootstraps until the nemesis turns it off"
      (is (some #{"--bootstrap-group"} (db/flags t "n1")))
      (db/update-flags! t "n1" assoc :bootstrap? false)
      (is (not (some #{"--bootstrap-group"} (db/flags t "n1")))))
    (testing "the peer list follows the atom"
      (db/update-flags! t "n4" assoc :peers ["n2" "n3"])
      (is (= "2ed425bb-1165-4059-8188-37560e9bc427:http://n2:9000/raft,http://n3:9000/raft"
             (group-flag (db/flags t "n4")))))))

(deftest kill-start-honours-hold-test
  (let [t     (test-map ["n1" "n2" "n3"])
        calls (atom [])]
    (with-redefs [db/start-node! (fn [_ node] (swap! calls conj node))]
      (testing "a held node is not started"
        (db/update-flags! t "n2" assoc :hold? true)
        (is (= :held (jdb/start! (db/db) t "n2")))
        (is (empty? @calls)))
      (testing "a node whose hold is released is started"
        (db/update-flags! t "n2" assoc :hold? false)
        (is (= :started (jdb/start! (db/db) t "n2")))
        (is (= ["n2"] @calls))))))

(deftest default-flags-test
  (testing "a test without the atom gets the initial flags of a cluster of voters"
    (let [flags (db/flags {:nodes ["n1" "n2" "n3"]} "n1")]
      (is (some #{"--bootstrap-group"} flags))
      (is (= "2ed425bb-1165-4059-8188-37560e9bc427:http://n2:9000/raft,http://n3:9000/raft"
             (group-flag flags))))))

(deftest purge-flags-test
  (testing "the evict options become server flags"
    (let [flags (db/flags {:nodes ["n1" "n2" "n3"] :evict-interval "PT0.5S" :evict-chunk-events 4}
                          "n2")]
      (is (= ["--evict-interval" "PT0.5S"]
             (take 2 (drop-while #(not= "--evict-interval" %) flags))))
      (is (= ["--evict-chunk-events" "4"]
             (take 2 (drop-while #(not= "--evict-chunk-events" %) flags))))))
  (testing "a run without them passes neither flag"
    (let [flags (db/flags {:nodes ["n1" "n2" "n3"]} "n2")]
      (is (not-any? #{"--evict-interval" "--evict-chunk-events"} flags)))))
