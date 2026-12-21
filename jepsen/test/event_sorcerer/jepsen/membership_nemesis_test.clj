(ns event-sorcerer.jepsen.membership-nemesis-test
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.client :as es-client]
            [event-sorcerer.jepsen.membership :as membership]
            [event-sorcerer.jepsen.membership-nemesis :as mn]
            [jepsen.nemesis :as n]))

(deftest handles-both-operations-test
  (is (= #{:membership :learner-probe} (n/fs (mn/nemesis)))))

(deftest package-test
  (let [pkg (mn/package {:interval 8})]
    (is (some? (:generator pkg)))
    (is (nil? (:final-generator pkg)))
    (is (some? (:nemesis pkg))))
  (is (some? mn/probe-generator)))

(deftest random-scenarios-test
  (testing ":init-again runs once, first, so the random mix leaves it out"
    (is (= #{:rotate-follower :rotate-leader :rotate-follower-dup :wipe-rejoin}
           (set mn/random-scenarios)))
    (is (= (count mn/scenarios) (count (set mn/scenarios))))))

(deftest every-scenario-is-dispatched-test
  (let [called (atom [])
        record (fn [k] (fn [& _] (swap! called conj k)))]
    (with-redefs [membership/rotate!      (fn [_ _ opts] (swap! called conj [:rotate opts]))
                  membership/wipe-rejoin! (record :wipe-rejoin)
                  membership/init-again!  (record :init-again)]
      (doseq [s mn/scenarios]
        (membership/run-scenario! {} (atom []) s)))
    (is (= [[:rotate {:victim :follower}]
            [:rotate {:victim :leader}]
            [:rotate {:victim :follower :dup? true}]
            :wipe-rejoin
            :init-again]
           @called)
        "each scenario in the generator's list reaches its function, in the list's order"))
  (testing "a scenario that the dispatch does not know throws"
    (is (thrown? clojure.lang.ExceptionInfo
                 (membership/run-scenario! {} (atom []) :no-such-scenario)))))

(defn- probe-result
  "The :result that probe-write gives when `es-client/publish` answers with `answer`, which is a
  response map or a Throwable to throw."
  [answer]
  (with-redefs [es-client/publish (fn [_ _ _] (if (instance? Throwable answer)
                                                (throw answer)
                                                answer))]
    (:result (#'mn/probe-write "n1" "w1"))))

(deftest probe-write-classification-test
  (testing "applied and duplicate outcomes are acknowledged"
    (is (= :acked (probe-result {:status 200 :body "es-outcome: applied\n"})))
    (is (= :acked (probe-result {:status 200 :body "es-outcome: duplicate\n"}))))
  (testing "a rejection, a 500, a 503 and a 504 are refusals"
    (is (= :refused (probe-result {:status 200 :body "es-outcome: rejected\n"})))
    (is (every? #{:refused} (map #(probe-result {:status % :body ""}) [500 503 504]))))
  (testing "other statuses and unreadable bodies show nothing about the server"
    (is (every? #{:error} (map #(probe-result {:status % :body ""}) [400 404 421 502])))
    (is (= :error (probe-result {:status 200 :body "no outcome here"}))))
  (testing "a timeout or a failed connection is no answer"
    (is (= :no-answer (probe-result (java.net.http.HttpTimeoutException. "timed out"))))
    (is (= :no-answer (probe-result (java.net.ConnectException. "refused")))))
  (testing "any other exception is a harness error"
    (is (= :error (probe-result (IllegalStateException. "bug"))))))
