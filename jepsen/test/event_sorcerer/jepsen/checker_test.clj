(ns event-sorcerer.jepsen.checker-test
  "Tests of the progress and mixed-consensus checks in event-sorcerer.jepsen.checker, on hand-built
  histories. Run them with `lein test` in jepsen/."
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.checker :as checker]
            [event-sorcerer.jepsen.client :as client]
            [event-sorcerer.jepsen.config :as config]))

(def nodes ["n1" "n2"])
(def topics ["jepsen-a"])

(defn id [n] (format "00000000-0000-0000-0000-%012d" n))

(def small config/id-length)
(def in-limit (- config/max-bundle-bytes 4096))
(def over-limit (+ config/max-bundle-bytes 1))

(defn write [n size]
  {:topic "jepsen-a" :id (id n) :size size})

(defn completed
  "An invoke and a completion for one write. `fields` is merged into the completion."
  [n size type fields]
  [{:type :invoke :f :write :value (write n size)}
   (merge {:type type :f :write :value (write n size)} fields)])

(defn final-read
  "A final read of `ns` (write numbers) on `node`, with the bodies' lengths from `sizes`."
  [node ns sizes]
  {:type :ok :f :read
   :value {:node    node
           :topics  {"jepsen-a" (mapv id ns)}
           :lengths {"jepsen-a" (zipmap (map id ns) (map #(or (sizes %) small) ns))}}})

(defn reads [ns sizes]
  (mapv #(final-read % ns sizes) nodes))

(defn check [history large?]
  (checker/check-history nodes topics (vec history) large?
                         checker/default-max-unacknowledged-share))

(def ok-small (completed 1 nil :ok {}))
(def ok-large (completed 2 in-limit :ok {}))
(def refused-over (completed 3 over-limit :fail {:error :too-large}))
(def sizes {2 in-limit})

(deftest parse-body-lengths-test
  (let [body (str "es-id: " (id 1) "\r\n\r\n" (id 1) "\r\n"
                  "es-id: " (id 2) "\r\n\r\n" (id 2) ":xxxx\r\n")]
    (is (= {(id 1) 36 (id 2) 41} (client/parse-body-lengths body)))
    (is (= {} (client/parse-body-lengths "es-topic: jepsen-a\r\n")))))

(deftest payload-test
  (is (= (id 1) (config/payload (id 1) nil)))
  (is (= 1000 (count (config/payload (id 1) 1000))))
  (is (= (str (id 1) ":xxx") (config/payload (id 1) (+ 36 1 3)))))

(deftest default-run-test
  (testing "small writes are valid without the flag"
    (is (true? (:valid? (check (concat ok-small (reads [1] {})) false)))))
  (testing "a missing large write is not checked without the flag"
    (is (true? (:valid? (check (concat ok-small refused-over (reads [1] {})) false))))))

(deftest large-payloads-test
  (testing "valid when large writes behave"
    (is (true? (:valid? (check (concat ok-small ok-large refused-over (reads [1 2] sizes)) true)))))
  (testing "unknown when no in-limit large write was acknowledged"
    (is (= :unknown (:valid? (check (concat ok-small refused-over (reads [1] {})) true)))))
  (testing "invalid when an over-limit write fails some other way"
    (let [other (completed 3 over-limit :fail {:error :client-error})]
      (is (false? (:valid? (check (concat ok-small ok-large other (reads [1 2] sizes)) true))))))
  (testing "valid when an over-limit write fails with no leader"
    (let [no-leader (completed 3 over-limit :fail {:error :no-leader})]
      (is (true? (:valid? (check (concat ok-small ok-large no-leader (reads [1 2] sizes)) true))))))
  (testing "unknown when an over-limit write is indeterminate"
    (let [info (completed 3 over-limit :info {:error :timeout})]
      (is (= :unknown (:valid? (check (concat ok-small ok-large info (reads [1 2] sizes)) true))))))
  (testing "invalid when an in-limit large write is refused"
    (doseq [error [:too-large :client-error]]
      (let [refused (completed 4 in-limit :fail {:error error})]
        (is (false? (:valid? (check (concat ok-small ok-large refused (reads [1 2] sizes)) true)))))))
  (testing "invalid when an over-limit write is acknowledged"
    (let [acked (completed 3 over-limit :ok {})]
      (is (false? (:valid? (check (concat ok-small ok-large acked (reads [1 2 3] sizes)) true))))))
  (testing "invalid when a body reads back with the wrong length"
    (is (false? (:valid? (check (concat ok-small ok-large (reads [1 2] {2 100})) true))))))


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
           (checker/heal-times
            (concat (nemesis-heal :stop-partition (* 10 sec))
                    (nemesis-heal :stop-shape (* 20 sec)))))))
  (testing "other operations are not heals"
    (is (= []
           (checker/heal-times
            (concat (nemesis-heal :start-partition (* 10 sec))
                    (timed-write (* 11 sec) (* 12 sec))))))))

(defn- publish-and-read
  "A history in which \"w1\" is written and acknowledged on topic \"t\", and both nodes finally read
  \"w1\" and \"p1\". `extra` is added to the history."
  [& extra]
  (concat [{:process 0 :type :invoke :f :write :time 1 :value {:topic "t" :id "w1"}}
           {:process 0 :type :ok :f :write :time 2 :value {:topic "t" :id "w1"}}
           {:process 1 :type :ok :f :read :time 3
            :value {:node "n1" :topics {"t" ["w1" "p1"]}
                    :lengths {"t" {"w1" config/id-length}}}}
           {:process 2 :type :ok :f :read :time 4
            :value {:node "n2" :topics {"t" ["w1" "p1"]}
                    :lengths {"t" {"w1" config/id-length}}}}]
          extra))

(deftest probe-ids-are-attempted-test
  (testing "an id that only a learner-probe step tried is not unexpected"
    (let [probe {:process :nemesis :type :info :f :learner-probe :time 5
                 :steps [{:action :learner-probe :probe-ids #{"p1"} :acked #{}}]}
          r     (checker/check-history ["n1" "n2"] ["t"] (publish-and-read probe) false 1)]
      (is (true? (:valid? r)))))
  (testing "the same id with no probe step is unexpected"
    (let [r (checker/check-history ["n1" "n2"] ["t"] (publish-and-read) false 1)]
      (is (false? (:valid? r)))
      (is (= ["p1"] (get-in r [:topics "t" :unexpected "n1"]))))))

(deftest no-expected-nodes-test
  (testing "with no node expected to hold a final read, the result is :unknown"
    (is (= :unknown (:valid? (checker/check-history [] ["t"] (publish-and-read) false 1))))))

(deftest check-progress-test
  (testing "a heal followed by an acknowledged write is valid"
    (let [h (concat (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) (* 16 sec))
                    (timed-write (* 100 sec) nil))
          r (checker/check-progress h)]
      (is (true? (:valid? r)))
      (is (= 1 (:heals-assessed r)))))
  (testing "a heal with no acknowledged write in the window is stalled"
    (let [h (concat (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) nil)
                    (timed-write (* 100 sec) (* 101 sec)))
          r (checker/check-progress h)]
      (is (false? (:valid? r)))
      (is (= 1 (count (:stalled-heals-at-ns r))))))
  (testing "a heal too close to the end is not assessed, so the result is unknown"
    (let [h (concat (nemesis-heal :stop-partition (* 50 sec))
                    (timed-write (* 60 sec) (* 61 sec)))
          r (checker/check-progress h)]
      (is (= :unknown (:valid? r)))
      (is (= 1 (:heals r)))
      (is (= 0 (:heals-assessed r)))))
  (testing "a history with no heals is valid"
    (is (true? (:valid? (checker/check-progress (timed-write (* 1 sec) (* 2 sec))))))))

(def mixed-nodes ["n1" "n2" "n3"])
(def projection "jepsen_rows")

(defn- row [id mode] {:topic projection :id id :mode mode})

(defn- acked
  "An invoke and an :ok completion of a write of `id` in `mode`."
  [id mode]
  [{:type :invoke :f :write-row :value (row id mode)}
   {:type :ok :f :write-row :value (row id mode)}])

(defn- indeterminate [id mode]
  [{:type :invoke :f :write-row :value (row id mode)}
   {:type :info :f :write-row :value (row id mode)}])

(defn- mixed-final-read [node ids]
  {:type :ok :f :read :value {:node node :topics {projection (vec ids)}}})

(defn- mixed-check [history] (checker/check-mixed-history mixed-nodes projection history))

(defn- mixed-writes [& specs] (vec (mapcat (fn [[id mode]] (acked id mode)) specs)))

(deftest everything-survives
  (let [r (mixed-check (concat (mixed-writes ["a" :required] ["b" :bypass])
                         (map #(mixed-final-read % ["a" "b"]) mixed-nodes)))]
    (is (true? (:valid? r)))
    (is (zero? (:bypassed-lost-count r)))))

(deftest a-lost-bypassed-row-is-legitimate
  (testing "the leader changed before the acknowledged bypassed row b replicated"
    (let [r (mixed-check (concat (mixed-writes ["a" :required] ["b" :bypass])
                           (map #(mixed-final-read % ["a"]) mixed-nodes)))]
      (is (true? (:valid? r)))
      (is (= 1 (:bypassed-lost-count r)))
      (is (= {"n1" ["b"] "n2" ["b"] "n3" ["b"]} (:lost-bypassed r)))
      (is (empty? (:lost-required r))))))

(deftest a-lost-required-row-is-a-violation
  (let [r (mixed-check (concat (mixed-writes ["a" :required] ["b" :bypass])
                         [(mixed-final-read "n1" ["a" "b"])
                          (mixed-final-read "n2" ["b"])
                          (mixed-final-read "n3" ["a" "b"])]))]
    (is (false? (:valid? r)))
    (is (= {"n2" ["a"]} (:lost-required r)))))

(deftest a-node-may-lack-a-bypassed-row-that-others-hold
  (let [r (mixed-check (concat (mixed-writes ["a" :required] ["b" :bypass])
                         [(mixed-final-read "n1" ["a" "b"])
                          (mixed-final-read "n2" ["a"])
                          (mixed-final-read "n3" ["a"])]))]
    (is (true? (:valid? r)))))

(deftest bypassed-rows-do-not-hide-a-difference-between-required-rows
  (let [r (mixed-check (concat (mixed-writes ["a" :required] ["b" :required] ["c" :bypass])
                         [(mixed-final-read "n1" ["a" "c" "b"])
                          (mixed-final-read "n2" ["a" "b"])
                          (mixed-final-read "n3" ["b" "a"])]))]
    (is (false? (:valid? r)))
    (is (= #{"n3"} (set (keys (:required-differs-from-first-node r)))))))

(deftest the-bypassed-lost-count-is-not-capped
  (let [ids (map #(format "b%03d" %) (range 30))
        r   (mixed-check (concat (mixed-writes ["a" :required])
                           (mapcat #(acked % :bypass) ids)
                           (map #(mixed-final-read % ["a"]) mixed-nodes)))]
    (is (true? (:valid? r)))
    (is (= 30 (:bypassed-lost-count r)))
    (is (= 20 (count (get-in r [:lost-bypassed "n1"]))))))

(deftest an-unacknowledged-row-may-be-present-or-absent
  (let [history (fn [ids] (concat (mixed-writes ["a" :required])
                                  (indeterminate "b" :required)
                                  (indeterminate "c" :bypass)
                                  (map #(mixed-final-read % ids) mixed-nodes)))]
    (is (true? (:valid? (mixed-check (history ["a"])))))
    (is (true? (:valid? (mixed-check (history ["a" "b" "c"])))))))

(deftest a-row-that-no-client-wrote-is-a-violation
  (let [r (mixed-check (concat (mixed-writes ["a" :required])
                         (map #(mixed-final-read % ["a" "ghost"]) mixed-nodes)))]
    (is (false? (:valid? r)))
    (is (= ["ghost"] (get (:invented r) "n1")))))

(deftest a-duplicated-row-is-a-violation
  (let [r (mixed-check (concat (mixed-writes ["a" :required] ["b" :bypass])
                         (map #(mixed-final-read % ["a" "b" "b"]) mixed-nodes)))]
    (is (false? (:valid? r)))
    (is (= ["b"] (get (:duplicated r) "n1")))))

(deftest a-node-without-a-final-read-is-unknown
  (let [r (mixed-check (concat (mixed-writes ["a" :required])
                         [(mixed-final-read "n1" ["a"])
                          (mixed-final-read "n2" ["a"])]))]
    (is (= :unknown (:valid? r)))
    (is (= ["n3"] (:nodes-without-final-read r)))))

(deftest no-acknowledged-required-write-is-unknown
  (let [r (mixed-check (concat (mixed-writes ["b" :bypass])
                         (map #(mixed-final-read % []) mixed-nodes)))]
    (is (= :unknown (:valid? r)))))

(deftest five-nodes-are-checked-like-three
  (let [five ["n1" "n2" "n3" "n4" "n5"]
        h    (concat (mixed-writes ["a" :required] ["b" :bypass])
                     (map #(mixed-final-read % ["a"]) (take 4 five))
                     [(mixed-final-read "n5" [])])
        r    (checker/check-mixed-history five projection h)]
    (is (false? (:valid? r)))
    (is (= {"n5" ["a"]} (:lost-required r)))
    (is (= 5 (count (:entries r))))))
