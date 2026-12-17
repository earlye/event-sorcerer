(ns event-sorcerer.jepsen.checker-test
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
