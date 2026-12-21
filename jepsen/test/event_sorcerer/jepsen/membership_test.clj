(ns event-sorcerer.jepsen.membership-test
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.http :as http]
            [event-sorcerer.jepsen.membership :as m]
            [jepsen.util :as util])
  (:import (java.net ConnectException)
           (java.net.http HttpConnectTimeoutException HttpTimeoutException)))

(def group "2ed425bb-1165-4059-8188-37560e9bc427")

(defn raw-metrics
  "A /cluster/{group}/metrics body as the harness parses it: keyword keys. `configs` is a vector of
  vectors of ids and `hosts` maps an id to a host."
  [id state term leader configs hosts]
  {:id id
   :state state
   :current_term term
   :current_leader leader
   :membership_config
   {:membership
    {:configs configs
     :nodes   (into {} (for [[i h] hosts]
                         [(keyword i) {:base_url (str "http://" h ":9000/raft/" group)}]))}}})

(def hosts {"a" "n1" "b" "n2" "c" "n3" "d" "n4"})

(deftest parse-metrics-test
  (testing "the reduced form has sets, the voters and the learners"
    (let [p (m/parse-metrics (raw-metrics "a" "Leader" 3 "a" [["a" "b" "c"]] hosts))]
      (is (= "a" (:id p)))
      (is (= 3 (:term p)))
      (is (= [#{"a" "b" "c"}] (:configs p)))
      (is (= #{"a" "b" "c"} (:voters p)))
      (is (= #{"d"} (:learners p)))
      (is (= "n4" (get (:nodes p) "d")))))
  (testing "a joint config is two sets, and the voters are their union"
    (let [p (m/parse-metrics (raw-metrics "a" "Leader" 3 "a" [["a" "b" "c"] ["a" "b" "d"]] hosts))]
      (is (= [#{"a" "b" "c"} #{"a" "b" "d"}] (:configs p)))
      (is (= #{"a" "b" "c" "d"} (:voters p)))
      (is (= #{} (:learners p)))))
  (testing "a node with no group state reports no config"
    (is (= [] (:configs (m/parse-metrics (raw-metrics "d" "Learner" 0 nil [[]] {}))))))
  (testing "nil stays nil"
    (is (nil? (m/parse-metrics nil)))))

(deftest classify-test
  (is (= :done (m/classify 200)))
  (is (= :follow (m/classify 307)))
  (is (= :retry (m/classify 503)))
  (is (= :retry (m/classify 500)))
  (testing "400, 409 and 502 are definite refusals"
    (is (every? #{:refused} (map m/classify [400 409 502]))))
  (testing "504 and anything else leave the outcome unknown"
    (is (every? #{:unknown} (map m/classify [504 404 421])))))

(defn polls [& entries]
  (into {} (for [[host p] (partition 2 entries)] [host (m/parse-metrics p)])))

(deftest leader-host-test
  (testing "the Leader with the highest term wins over a stale one"
    (let [ps (polls "n1" (raw-metrics "a" "Leader" 2 "a" [["a" "b" "c"]] hosts)
                    "n2" (raw-metrics "b" "Leader" 5 "b" [["a" "b" "c"]] hosts)
                    "n3" (raw-metrics "c" "Follower" 5 "b" [["a" "b" "c"]] hosts))]
      (is (= "n2" (m/leader-host ps)))))
  (testing "with no Leader, a node's current_leader is resolved to a host"
    (let [ps (polls "n2" (raw-metrics "b" "Follower" 5 "c" [["a" "b" "c"]] hosts))]
      (is (= "n3" (m/leader-host ps)))))
  (testing "nothing is known"
    (is (nil? (m/leader-host {})))
    (is (nil? (m/leader-host (polls "n4" (raw-metrics "d" "Learner" 0 nil [[]] {})))))))

(deftest view-test
  (let [ps (polls "n1" (raw-metrics "a" "Leader" 5 "a" [["a" "b" "c"] ["a" "b" "d"]] hosts)
                  "n2" (raw-metrics "b" "Follower" 5 "a" [["a" "b" "c"]] hosts))
        v  (m/view ps)]
    (testing "the voters are the newest config of the leader"
      (is (= "n1" (:leader v)))
      (is (= #{"a" "b" "d"} (:voters v)))
      (is (= #{"n1" "n2" "n4"} (m/voter-hosts v))))
    (testing "ids and hosts convert both ways"
      (is (= "d" (m/host->id (:nodes v) "n4")))
      (is (nil? (m/host->id (:nodes v) "n9")))))
  (testing "without a leader the report with the highest term is used"
    (let [v (m/view (polls "n2" (raw-metrics "b" "Follower" 4 nil [["a" "b" "c"]] hosts)
                           "n3" (raw-metrics "c" "Follower" 6 nil [["a" "b"]] hosts)))]
      (is (nil? (:leader v)))
      (is (= #{"a" "b"} (:voters v))))))

(deftest routes-test
  (is (= (str "/cluster/" group "/add-learner") (m/admin-route "add-learner")))
  (is (= (str "http://n4:9000/raft/" group) (m/raft-url "n4"))))

;; ---------------------------------------------------------------------------------------------
;; Sending a change, with the HTTP call and the metrics poll replaced

(defn stub-posts
  "Runs `f` with `http/post-json` answering from `responses`, one per call, and the last one for
  every call after that. A response that is a Throwable is thrown. `poll-nodes` answers `ps`, the
  pauses are short and the deadline is 200 ms. Returns [(f) the urls that were posted to]."
  [ps responses f]
  (let [urls  (atom [])
        queue (atom responses)]
    (with-redefs [http/post-json (fn [url _body _timeout]
                                   (swap! urls conj url)
                                   (let [r (first @queue)]
                                     (when (next @queue) (swap! queue rest))
                                     (if (instance? Throwable r) (throw r) r)))
                  m/poll-nodes (fn [_] ps)
                  m/retry-pause-ms 1
                  m/request-deadline-ms 200]
      (util/with-relative-time
        (let [r (f)] [r @urls])))))

(defn url-of [host route] (str (http/base-url host config/port) route))

(def cands ["n1" "n2" "n3"])
(def promote-route (m/admin-route "promote-learners"))

(deftest call-test
  (testing "200 is :ok and the body is parsed"
    (let [[r urls] (stub-posts {} [{:status 200 :body "[\"a\",\"b\"]"}]
                               #(m/call! cands promote-route ["a"]))]
      (is (= :ok (:outcome r)))
      (is (= ["a" "b"] (:body r)))
      (is (= [(url-of "n1" promote-route)] urls) "the first candidate and the route")))
  (testing "400 is :fail"
    (let [[r _] (stub-posts {} [{:status 400 :body "refused"}]
                            #(m/call! cands promote-route ["a"]))]
      (is (= :fail (:outcome r)))
      (is (= 400 (:status r)))))
  (testing "a 307 is followed to its location"
    (let [there    (url-of "n2" promote-route)
          [r urls] (stub-posts {} [{:status 307 :location there} {:status 200 :body "[]"}]
                               #(m/call! cands promote-route ["a"]))]
      (is (= :ok (:outcome r)))
      (is (= 2 (:attempts r)))
      (is (= "n2" (:node r)))
      (is (= [(url-of "n1" promote-route) there] urls))))
  (testing "a 503 is retried"
    (let [[r urls] (stub-posts {} [{:status 503 :body ""} {:status 200 :body "[]"}]
                               #(m/call! cands promote-route ["a"]))]
      (is (= :ok (:outcome r)))
      (is (= 2 (count urls)))))
  (testing "a 503 is retried at the leader that the polls name, not at the next candidate"
    (let [ps       (polls "n3" (raw-metrics "c" "Leader" 4 "c" [["a" "b" "c"]] hosts))
          [r urls] (stub-posts ps [{:status 503 :body ""} {:status 200 :body "[]"}]
                               #(m/call! cands promote-route ["a"]))]
      (is (= :ok (:outcome r)))
      (is (= [(url-of "n1" promote-route) (url-of "n3" promote-route)] urls))))
  (testing "a timeout leaves it unknown"
    (let [[r _] (stub-posts {} [(HttpTimeoutException. "timed out")]
                            #(m/call! cands promote-route ["a"]))]
      (is (= :info (:outcome r)))
      (is (= :exception (:error r)))))
  (testing "refused connections until the deadline are :fail, because nothing was sent"
    (let [[r _] (stub-posts {} [(ConnectException. "refused")]
                            #(m/call! cands promote-route ["a"]))]
      (is (= :fail (:outcome r)))
      (is (= :unreachable (:error r)))))
  (testing "a connect timeout means that nothing was sent, so the next candidate is tried"
    (let [[r urls] (stub-posts {} [(HttpConnectTimeoutException. "connect timed out")
                                   {:status 200 :body "[]"}]
                               #(m/call! cands promote-route ["a"]))]
      (is (= :ok (:outcome r)))
      (is (= [(url-of "n1" promote-route) (url-of "n2" promote-route)] urls))))
  (testing "connect timeouts until the deadline are :fail, like refused connections"
    (let [[r _] (stub-posts {} [(HttpConnectTimeoutException. "connect timed out")]
                            #(m/call! cands promote-route ["a"]))]
      (is (= :fail (:outcome r)))
      (is (= :unreachable (:error r)))))
  (testing "a 500 until the deadline is :info, because the change may have been applied"
    (let [[r _] (stub-posts {} [{:status 500 :body "busy"}]
                            #(m/call! cands promote-route ["a"]))]
      (is (= :info (:outcome r)))
      (is (= :deadline (:error r)))))
  (testing "a refusal after a 500 is :info, because the first attempt may have been applied"
    (let [[r _] (stub-posts {} [{:status 500 :body "busy"} {:status 400 :body "already a voter"}]
                            #(m/call! cands promote-route ["a"]))]
      (is (= :info (:outcome r)))
      (is (= :refused-after-retry (:error r))))))

(deftest run-step-test
  (testing "the candidates come first and the route second"
    (let [acc      (atom [])
          [s urls] (stub-posts {} [{:status 200 :body "[\"a\",\"d\"]"}]
                               #(m/run-step! acc :promote cands promote-route ["d"]
                                             {:ids #{"d"}}))]
      (is (= [(url-of "n1" promote-route)] urls))
      (is (= [s] @acc))
      (is (= :promote (:action s)))
      (is (= :ok (:outcome s)))
      (is (= #{"a" "d"} (:voters-after s)))))
  (testing "an exception inside call! is recorded as an :info step and not lost"
    (let [acc (atom [])
          s   (with-redefs [m/call! (fn [& _] (throw (ex-info "bad body" {})))]
                (util/with-relative-time
                  (m/run-step! acc :promote cands promote-route ["d"] {:ids #{"d"}})))]
      (is (= [s] @acc))
      (is (= :info (:outcome s)))
      (is (= :exception (:error s)))
      (is (re-find #"bad body" (:detail s)))
      (is (= #{"d"} (:ids s)))))
  (testing "the :ask hosts are polled for the leader on a retry, and :ask is not recorded"
    (let [acc      (atom [])
          asked    (atom [])
          ps       (polls "n3" (raw-metrics "c" "Leader" 4 "c" [["a" "b" "c"]] hosts))
          [s urls] (stub-posts ps [{:status 503 :body ""} {:status 200 :body "[]"}]
                               #(with-redefs [m/poll-nodes (fn [nodes] (swap! asked conj nodes) ps)]
                                  (m/run-step! acc :remove-voters cands promote-route ["a"]
                                               {:ids #{"a"} :ask ["n2" "n3"]})))]
      (is (= [["n2" "n3"]] @asked))
      (is (= [(url-of "n1" promote-route) (url-of "n3" promote-route)] urls))
      (is (= :ok (:outcome s)))
      (is (not (contains? s :ask)))
      (is (not (contains? (first @acc) :ask)))))
  (testing "with dup? the request is sent three times and the steps are recorded"
    (let [acc      (atom [])
          [_ urls] (stub-posts {} [{:status 200 :body "[]"}]
                               #(m/request! acc true :promote cands promote-route ["d"] {}))]
      (is (= 3 (count urls)))
      (is (every? #{(url-of "n1" promote-route)} urls))
      (is (= 3 (count @acc))))))

(deftest rotate-test
  (let [test-map {:nodes ["n1" "n2" "n3" "n4" "n5"]}]
    (testing "the add-learner request goes to the leader, on its own route"
      (let [ps       (polls "n1" (raw-metrics "a" "Leader" 3 "a" [["a" "b" "c"]] hosts)
                            "n2" (raw-metrics "b" "Follower" 3 "a" [["a" "b" "c"]] hosts)
                            "n3" (raw-metrics "c" "Follower" 3 "a" [["a" "b" "c"]] hosts)
                            "n4" (raw-metrics "d" "Learner" 0 nil [[]] {}))
            acc      (atom [])
            [_ urls] (stub-posts ps [{:status 400 :body "no"}]
                                 #(m/rotate! test-map acc {:victim :follower}))]
        (is (= [(url-of "n1" (m/admin-route "add-learner"))] urls))
        (is (= [:add-learner] (map :action @acc)))
        (is (= :fail (:outcome (first @acc))) "a refused add stops the scenario")))
    (testing "with no leader the scenario is skipped and nothing is sent"
      (let [acc      (atom [])
            [_ urls] (stub-posts {} [{:status 200 :body "[]"}]
                                 #(m/rotate! test-map acc {:victim :leader}))]
        (is (empty? urls))
        (is (= [:skip] (map :action @acc)))
        (is (= :skipped (:outcome (first @acc))))))
    (testing "a spare that reports no member id is skipped"
      (let [ps       (polls "n1" (raw-metrics "a" "Leader" 3 "a" [["a" "b" "c"]] hosts)
                            "n4" (assoc (raw-metrics "d" "Learner" 0 nil [[]] {}) :id nil))
            acc      (atom [])
            [_ urls] (stub-posts ps [{:status 200 :body "[]"}]
                                 #(m/rotate! test-map acc {:victim :follower}))]
        (is (empty? urls))
        (is (= [:skip] (map :action @acc)))))))
