(ns event-sorcerer.jepsen.checker-test
  "Tests of the read and progress checks on hand-built histories."
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.checker :as c]))

(def nodes ["n1" "n2" "n3"])
(def topics ["t"])

(defn write [process id type]
  [{:type :invoke :f :write :process process :value {:topic "t" :id id}}
   {:type type :f :write :process process :value {:topic "t" :id id}}])

(defn read-ok
  "An ok read by `process` at `node` that returned `ids` for topic t. `final?` marks a final read."
  [process node ids & [final?]]
  (let [op {:f :read :process process}
        op (if final? (assoc op :final true) op)]
    [(assoc op :type :invoke :value nil)
     (assoc op :type :ok :value {:node node :topics {"t" (vec ids)}})]))

(defn read-failed [process node]
  [{:type :invoke :f :read :process process :value nil}
   {:type :fail :f :read :process process :value nil :node node :error "down"}])

(defn final-reads
  "A final read of `ids` on every node, by process 0 to 2."
  [ids]
  (mapcat (fn [p n] (read-ok p n ids true)) [0 1 2] nodes))

(defn check [& ops]
  (c/check-history nodes topics (vec (apply concat ops)) 1.0))

(deftest passing-history
  (let [r (check (write 0 "a" :ok)
                 (read-ok 0 "n1" ["a"])
                 (write 1 "b" :ok)
                 (read-ok 0 "n1" ["a" "b"])
                 (read-ok 1 "n2" [])
                 (final-reads ["a" "b"]))]
    (is (true? (:valid? r)))
    (is (= 3 (get-in r [:reads-during-run :ok])))
    (is (true? (get-in r [:reads-not-lost :valid?])))
    (is (true? (get-in r [:monotonic-reads :valid?])))))

(deftest reads-may-observe-unacknowledged-writes
  (testing "an :info write that a read saw and that survived is fine"
    (let [r (check (write 0 "a" :ok)
                   (write 1 "b" :info)
                   (read-ok 0 "n1" ["a" "b"])
                   (final-reads ["a" "b"]))]
      (is (true? (:valid? r))))))

(deftest read-of-data-later-lost
  (testing "an id that a read saw during the run and the final state lacks"
    (let [r (check (write 0 "a" :ok)
                   (write 1 "b" :info)
                   (read-ok 0 "n1" ["a" "b"])
                   (final-reads ["a"]))]
      (is (false? (:valid? r)))
      (is (= {"t" ["b"]} (get-in r [:reads-not-lost :lost])))))
  (testing "an id that no write attempted"
    (let [r (check (write 0 "a" :ok)
                   (read-ok 0 "n1" ["a" "ghost"])
                   (final-reads ["a"]))]
      (is (false? (:valid? r)))
      (is (= {"t" ["ghost"]} (get-in r [:reads-not-lost :unexpected]))))))

(deftest non-monotonic-reads
  (testing "the same process and node loses an id"
    (let [r (check (write 0 "a" :ok)
                   (write 1 "b" :ok)
                   (read-ok 0 "n1" ["a" "b"])
                   (read-ok 0 "n1" ["a"])
                   (final-reads ["a" "b"]))]
      (is (false? (:valid? r)))
      (is (= [{:process 0 :node "n1" :topic "t" :read-number 1 :lost ["b"]}]
             (get-in r [:monotonic-reads :violations])))))
  (testing "reads from different nodes are not compared"
    (let [r (check (write 0 "a" :ok)
                   (read-ok 0 "n1" ["a"])
                   (read-ok 0 "n2" [])
                   (final-reads ["a"]))]
      (is (true? (:valid? r))))))

(deftest failed-reads-are-ignored
  (let [r (check (write 0 "a" :ok)
                 (read-ok 0 "n1" ["a"])
                 (read-failed 0 "n1")
                 (read-failed 1 "n2")
                 (final-reads ["a"]))]
    (is (true? (:valid? r)))
    (is (= 2 (get-in r [:reads-during-run :failed])))))

(deftest no-successful-read-during-the-run-is-unknown
  (let [r (check (write 0 "a" :ok)
                 (read-failed 0 "n1")
                 (final-reads ["a"]))]
    (is (= :unknown (:valid? r)))))

(def sec (* 1000 1000 1000))

(defn nemesis-heal
  "The two entries (invocation and completion) that the nemesis logs for one heal."
  [f t]
  [{:process :nemesis :type :info :f f :time t}
   {:process :nemesis :type :info :f f :time (inc t)}])

(defn timed-write
  "A write that is invoked at `invoke-t` and, when `ok-t` is not nil, acknowledged at `ok-t`."
  [invoke-t ok-t]
  (cond-> [{:process 0 :type :invoke :f :write :time invoke-t}]
    ok-t (conj {:process 0 :type :ok :f :write :time ok-t})))


(deftest heal-times-test
  (testing "each invocation and completion pair is one heal, at the completion time"
    (is (= [(inc (* 10 sec)) (inc (* 20 sec))]
           (c/heal-times
            (concat (nemesis-heal :stop-partition (* 10 sec))
                    (nemesis-heal :stop-shape (* 20 sec)))))))
  (testing "other operations are not heals"
    (is (= []
           (c/heal-times
            (concat (nemesis-heal :start-partition (* 10 sec))
                    (timed-write (* 11 sec) (* 12 sec))))))))

(deftest check-progress-test
  (testing "a heal followed by an acknowledged write is valid"
    (let [h (concat (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) (* 16 sec))
                    (timed-write (* 100 sec) nil))
          r (c/check-progress h)]
      (is (true? (:valid? r)))
      (is (= 1 (:heals-assessed r)))))
  (testing "a heal with no acknowledged write in the window is stalled"
    (let [h (concat (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) nil)
                    (timed-write (* 100 sec) (* 101 sec)))
          r (c/check-progress h)]
      (is (false? (:valid? r)))
      (is (= 1 (count (:stalled-heals-at-ns r))))))
  (testing "a heal too close to the end is not assessed, so the result is unknown"
    (let [h (concat (nemesis-heal :stop-partition (* 50 sec))
                    (timed-write (* 60 sec) (* 61 sec)))
          r (c/check-progress h)]
      (is (= :unknown (:valid? r)))
      (is (= 1 (:heals r)))
      (is (= 0 (:heals-assessed r)))))
  (testing "a history with no heals is valid"
    (is (true? (:valid? (c/check-progress (timed-write (* 1 sec) (* 2 sec))))))))
