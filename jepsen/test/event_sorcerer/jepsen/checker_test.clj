(ns event-sorcerer.jepsen.checker-test
  "Tests of the checks on hand-built histories, including the progress and mixed-consensus checks.
  Run them with `lein test` in jepsen/."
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
  {:type :ok :f :read :final true
   :value {:node    node
           :topics  {"jepsen-a" (mapv id ns)}
           :lengths {"jepsen-a" (zipmap (map id ns) (map #(or (sizes %) small) ns))}}})

(defn reads [ns sizes]
  (mapv #(final-read % ns sizes) nodes))

(def run-read
  "A successful read during the run. Without one, the result is :unknown."
  {:type :ok :f :read :process 0 :value {:node "n1" :topics {} :lengths {}}})

(defn check [history large?]
  (checker/check-history nodes topics (cons run-read history) large?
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

;; Reads during the run (checks 7 and 8). These use `nodes` and `topics` from above.

(def run-topic "jepsen-a")

(defn rw-write [process id type]
  [{:type :invoke :f :write :process process :value {:topic run-topic :id id}}
   {:type type :f :write :process process :value {:topic run-topic :id id}}])

(defn read-ok
  "An ok read by `process` at `node` that returned `ids`. `final?` marks a final read."
  [process node ids & [final?]]
  (let [op (cond-> {:f :read :process process} final? (assoc :final true))]
    [(assoc op :type :invoke :value nil)
     (assoc op :type :ok
            :value {:node    node
                    :topics  {run-topic (vec ids)}
                    :lengths {run-topic (zipmap ids (repeat small))}})]))

(defn read-failed [process node]
  [{:type :invoke :f :read :process process :value nil}
   {:type :fail :f :read :process process :value nil :node node :error "down"}])

(defn rw-final-reads
  "A final read of `ids` on every node, by processes 0, 1, ..."
  [ids]
  (mapcat (fn [p n] (read-ok p n ids true)) (range) nodes))

(defn rw-check [& ops]
  (checker/check-history nodes topics (vec (apply concat ops)) false 1.0))

(deftest passing-read-history
  (let [r (rw-check (rw-write 0 "a" :ok)
                    (read-ok 0 "n1" ["a"])
                    (rw-write 1 "b" :ok)
                    (read-ok 0 "n1" ["a" "b"])
                    (read-ok 1 "n2" [])
                    (rw-final-reads ["a" "b"]))]
    (is (true? (:valid? r)))
    (is (= 3 (get-in r [:reads-during-run :ok])))
    (is (true? (get-in r [:reads-not-lost :valid?])))
    (is (true? (get-in r [:monotonic-reads :valid?])))))

(deftest reads-may-observe-unacknowledged-writes
  (testing "an :info write that a read saw and that survived is fine"
    (let [r (rw-check (rw-write 0 "a" :ok)
                      (rw-write 1 "b" :info)
                      (read-ok 0 "n1" ["a" "b"])
                      (rw-final-reads ["a" "b"]))]
      (is (true? (:valid? r))))))

(deftest read-of-data-later-lost
  (testing "an id that a read saw during the run and the final state lacks"
    (let [r (rw-check (rw-write 0 "a" :ok)
                      (rw-write 1 "b" :info)
                      (read-ok 0 "n1" ["a" "b"])
                      (rw-final-reads ["a"]))]
      (is (false? (:valid? r)))
      (is (= {run-topic ["b"]} (get-in r [:reads-not-lost :lost])))))
  (testing "an id that no write attempted"
    (let [r (rw-check (rw-write 0 "a" :ok)
                      (read-ok 0 "n1" ["a" "ghost"])
                      (rw-final-reads ["a"]))]
      (is (false? (:valid? r)))
      (is (= {run-topic ["ghost"]} (get-in r [:reads-not-lost :unexpected]))))))

(deftest non-monotonic-reads
  (testing "the same process and node loses an id"
    (let [r (rw-check (rw-write 0 "a" :ok)
                      (rw-write 1 "b" :ok)
                      (read-ok 0 "n1" ["a" "b"])
                      (read-ok 0 "n1" ["a"])
                      (rw-final-reads ["a" "b"]))]
      (is (false? (:valid? r)))
      (is (= [{:process 0 :node "n1" :topic run-topic :read-number 1 :lost ["b"]}]
             (get-in r [:monotonic-reads :violations])))))
  (testing "reads from different nodes are not compared"
    (let [r (rw-check (rw-write 0 "a" :ok)
                      (read-ok 0 "n1" ["a"])
                      (read-ok 0 "n2" [])
                      (rw-final-reads ["a"]))]
      (is (true? (:valid? r))))))

(deftest failed-reads-are-ignored
  (let [r (rw-check (rw-write 0 "a" :ok)
                    (read-ok 0 "n1" ["a"])
                    (read-failed 0 "n1")
                    (read-failed 1 "n2")
                    (rw-final-reads ["a"]))]
    (is (true? (:valid? r)))
    (is (= 2 (get-in r [:reads-during-run :failed])))))

(deftest no-successful-read-during-the-run-is-unknown
  (let [r (rw-check (rw-write 0 "a" :ok)
                    (read-failed 0 "n1")
                    (rw-final-reads ["a"]))]
    (is (= :unknown (:valid? r)))))


(def topics-t ["t"])

(defn- write-t [id & {:keys [ttl ack?] :or {ack? true}}]
  (let [value (cond-> {:topic "t" :id id} ttl (assoc :ttl "PT1S"))]
    (cond-> [{:type :invoke :f :write :process 0 :value value}]
      ack? (conj {:type :ok :f :write :process 0 :value value}))))

(defn- final-read-t [node ids]
  {:type :ok :f :read :process 0
   :value {:node    node
           :topics  {"t" ids}
           :lengths {"t" (zipmap ids (repeat config/id-length))}}})

(defn- peek-op [node ids & {:keys [type target?] :or {type :ok target? true}}]
  {:type type :f :peek :process 0 :value {:node node :target? target? :topics {"t" ids}}})

(defn- nemesis-op [f value]
  {:type :info :process :nemesis :f f :value value})

(defn- metrics-op [node snapshot purged]
  {:type :ok :f :metrics :process 0 :value {:node node :snapshot snapshot :purged purged}})

(defn- check-t
  "The result of the three safety checks, with the share-of-unacknowledged-writes check turned off."
  [history]
  (checker/check-history nodes topics-t history false 1.0))

(deftest an-expired-ttl-id-missing-everywhere-is-valid
  (let [result (check-t (concat (write-t "a") (write-t "b" :ttl true)
                              [(final-read-t "n1" ["a"]) (final-read-t "n2" ["a"])]))]
    (is (true? (:valid? result)))
    (is (empty? (get-in result [:topics "t" :lost])))))

(deftest a-ttl-id-on-one-node-and-not-another-is-invalid
  (let [result (check-t (concat (write-t "a") (write-t "b" :ttl true)
                              [(final-read-t "n1" ["a" "b"]) (final-read-t "n2" ["a"])]))]
    (is (false? (:valid? result)))
    (is (= ["b"] (get-in result [:topics "t" :expired-on-some-nodes-only])))))

(deftest a-non-ttl-id-missing-from-a-node-is-lost
  (let [result (check-t (concat (write-t "a") (write-t "c")
                              [(final-read-t "n1" ["a" "c"]) (final-read-t "n2" ["a"])]))]
    (is (false? (:valid? result)))
    (is (= {"n2" ["c"]} (get-in result [:topics "t" :lost])))))

(deftest a-reordered-topic-is-reported-as-diverged
  (let [result (check-t (concat (write-t "a") (write-t "b") (write-t "c")
                              [(final-read-t "n1" ["a" "b" "c"]) (final-read-t "n2" ["a" "c" "b"])]))
        diverged (get-in result [:topics "t" :differs-from-first-node])]
    (is (false? (:valid? result)))
    (is (= #{"n2"} (set (keys diverged))))
    (is (= 1 (:index (get diverged "n2"))))))

(deftest diverged-ignores-the-position-of-expirable-ids
  (let [result (check-t (concat (write-t "a") (write-t "b") (write-t "x" :ttl true)
                              [(final-read-t "n1" ["a" "x" "b"]) (final-read-t "n2" ["a" "b" "x"])]))]
    (is (empty? (get-in result [:topics "t" :differs-from-first-node])))
    (is (true? (:valid? result)))))

(deftest an-id-that-no-client-tried-to-publish-is-invalid
  (let [result (check-t (concat (write-t "a")
                              [(final-read-t "n1" ["a" "z"]) (final-read-t "n2" ["a" "z"])]))]
    (is (false? (:valid? result)))
    (is (= {"n1" ["z"] "n2" ["z"]} (get-in result [:topics "t" :unexpected])))))

(deftest a-missing-final-read-is-unknown
  (let [result (check-t (concat (write-t "a") [(final-read-t "n1" ["a"])]))]
    (is (= :unknown (:valid? result)))
    (is (= ["n2"] (:nodes-without-final-read result)))))

(deftest expirable-ids-are-the-ttl-writes
  (is (= #{"b"} (checker/expirable-ids (concat (write-t "a") (write-t "b" :ttl true))))))

(deftest expiry-mismatches-lists-ids-that-only-some-nodes-hold
  (is (= ["b"] (checker/expiry-mismatches #{"b" "c"} {"n1" ["a" "b"] "n2" ["a"]})))
  (is (= [] (checker/expiry-mismatches #{"b"} {"n1" ["a" "b"] "n2" ["b"]})))
  (is (= [] (checker/expiry-mismatches #{"b"} {}))))

(deftest peek-violations-reports-a-duplicate-id
  (let [{:keys [peeks problems]} (checker/peek-violations #{"a" "b"} [(peek-op "n2" ["a" "a"])])]
    (is (= 1 peeks))
    (is (= [{:node "n2" :topic "t" :duplicated ["a"] :unexpected []}] problems))))

(deftest peek-violations-reports-an-unattempted-id
  (let [{:keys [problems]} (checker/peek-violations #{"a" "b"} [(peek-op "n2" ["a" "z"])])]
    (is (= [{:node "n2" :topic "t" :duplicated [] :unexpected ["z"]}] problems))))

(deftest peek-violations-accepts-a-read-that-is-merely-behind
  (let [{:keys [peeks problems]} (checker/peek-violations #{"a" "b"} [(peek-op "n2" ["a"])])]
    (is (= 1 peeks))
    (is (empty? problems))))

(deftest peek-violations-ignores-failed-and-indeterminate-peeks
  (let [{:keys [peeks problems]} (checker/peek-violations
                                  #{"a"}
                                  [(peek-op "n2" ["a" "a"] :type :fail)
                                   (peek-op "n2" ["z"] :type :info)])]
    (is (= 0 peeks))
    (is (empty? problems))))

(deftest checkpoint-targets-takes-only-completed-resume-and-wipe-operations
  (let [history [{:type :invoke :process :nemesis :f :resume-follower}
                 (nemesis-op :lag-follower {:node "n1" :fell-behind-index 3})
                 (nemesis-op :resume-follower {:node "n2" :fell-behind-index 10 :leader-purged 20})
                 (nemesis-op :resume-follower {:how :pause})
                 (nemesis-op :wipe-rejoin {:node "n3" :fell-behind-index -1 :leader-purged 5})
                 {:type :ok :process 0 :f :resume-follower :value {:node "n1"}}]]
    (is (= [{:node "n2" :fell-behind-index 10 :leader-purged 20}
            {:node "n3" :fell-behind-index -1 :leader-purged 5}]
           (checker/checkpoint-targets history)))))

(def target {:node "n2" :fell-behind-index 10 :leader-purged 20})

(defn- installed? [target metrics]
  (-> (checker/checkpoint-installed [target] metrics) first :installed?))

(deftest checkpoint-installed-needs-a-snapshot-and-purges-past-the-node
  (is (true? (installed? target {"n2" {:snapshot 25 :purged 22}})))
  (testing "no snapshot"
    (is (false? (installed? target {"n2" {:snapshot nil :purged 22}}))))
  (testing "purged at the index the node had applied"
    (is (false? (installed? target {"n2" {:snapshot 25 :purged 10}}))))
  (testing "purged one past it"
    (is (true? (installed? target {"n2" {:snapshot 25 :purged 11}}))))
  (testing "the leader had not purged past the node"
    (is (false? (installed? (assoc target :leader-purged 10) {"n2" {:snapshot 25 :purged 22}})))
    (is (false? (installed? (assoc target :leader-purged nil) {"n2" {:snapshot 25 :purged 22}}))))
  (testing "no final metrics for the node"
    (is (false? (installed? target {})))))

(deftest checkpoint-installed-accepts-a-wiped-node-with-any-purge
  (let [wiped {:node "n2" :fell-behind-index -1 :leader-purged 0}]
    (is (true? (installed? wiped {"n2" {:snapshot 5 :purged 0}})))))

(deftest final-metrics-keeps-the-last-ok-reading-per-node
  (let [history [(metrics-op "n1" 1 1)
                 (metrics-op "n1" 2 2)
                 (assoc (metrics-op "n1" 9 9) :type :fail)
                 (metrics-op "n2" 3 3)]]
    (is (= {"n1" {:node "n1" :snapshot 2 :purged 2}
            "n2" {:node "n2" :snapshot 3 :purged 3}}
           (checker/final-metrics history)))))

(def resumed (nemesis-op :resume-follower {:node "n2" :fell-behind-index 10 :leader-purged 20}))

(defn- verdict [result history]
  (checker/with-checkpoint-checks result history))

(deftest with-checkpoint-checks-passes-when-covered
  (let [out (verdict {:valid? true}
                     [resumed (metrics-op "n2" 25 22) (peek-op "n2" [])])]
    (is (true? (:valid? out)))
    (is (true? (get-in out [:checkpoint :installed?])))
    (is (true? (get-in out [:peeks :valid?])))))

(deftest with-checkpoint-checks-is-unknown-without-an-installed-checkpoint
  (let [out (verdict {:valid? true}
                     [resumed (metrics-op "n2" nil nil) (peek-op "n2" [])])]
    (is (= :unknown (:valid? out)))
    (is (false? (get-in out [:checkpoint :installed?])))))

(deftest with-checkpoint-checks-is-unknown-when-there-were-no-targets
  (is (= :unknown (:valid? (verdict {:valid? true} [(peek-op "n2" [])])))))

(deftest with-checkpoint-checks-fails-on-a-bad-peek
  (let [out (verdict {:valid? true}
                     [resumed (metrics-op "n2" 25 22) (peek-op "n2" ["z"])])]
    (is (false? (:valid? out)))
    (is (false? (get-in out [:peeks :valid?])))))

(deftest with-checkpoint-checks-keeps-an-invalid-result-invalid
  (is (false? (:valid? (verdict {:valid? false}
                                [resumed (metrics-op "n2" 25 22) (peek-op "n2" [])])))))

(deftest with-checkpoint-checks-ignores-a-peek-taken-before-a-target-was-named
  (is (= :unknown (:valid? (verdict {:valid? true}
                                    [(peek-op "n2" [] :target? false)
                                     resumed
                                     (metrics-op "n2" 25 22)])))))

(deftest with-checkpoint-checks-is-unknown-without-a-peek-from-the-target
  (testing "no peek at all"
    (is (= :unknown (:valid? (verdict {:valid? true} [resumed (metrics-op "n2" 25 22)])))))
  (testing "only a peek from another node"
    (is (= :unknown (:valid? (verdict {:valid? true}
                                      [resumed (metrics-op "n2" 25 22) (peek-op "n1" [])])))))
  (testing "only a failed peek from the target"
    (is (= :unknown (:valid? (verdict {:valid? true}
                                      [resumed (metrics-op "n2" 25 22)
                                       (peek-op "n2" [] :type :fail)]))))))

(def sec (* 1000 1000 1000))

(defn nemesis-heal
  "The two entries (invocation and completion) that the nemesis logs for one heal."
  [f t]
  [{:process :nemesis :type :info :f f :time t}
   {:process :nemesis :type :info :f f :time (inc t)}])

(defn node-fault
  "The completion that the nemesis logs for an operation `f` that paused, resumed, killed or
  started the nodes in `outcomes`, a map of node to outcome."
  [f t outcomes]
  [{:process :nemesis :type :info :f f :time t :value outcomes}])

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
          r (checker/check-progress h 3)]
      (is (true? (:valid? r)))
      (is (= 1 (:heals-assessed r)))))
  (testing "a heal with no acknowledged write in the window is stalled"
    (let [h (concat (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) nil)
                    (timed-write (* 100 sec) (* 101 sec)))
          r (checker/check-progress h 3)]
      (is (false? (:valid? r)))
      (is (= 1 (count (:stalled-heals-at-ns r))))))
  (testing "a heal too close to the end is not assessed, so the result is unknown"
    (let [h (concat (nemesis-heal :stop-partition (* 50 sec))
                    (timed-write (* 60 sec) (* 61 sec)))
          r (checker/check-progress h 3)]
      (is (= :unknown (:valid? r)))
      (is (= 1 (:heals r)))
      (is (= 0 (:heals-assessed r)))))
  (testing "a history with no heals is valid"
    (is (true? (:valid? (checker/check-progress (timed-write (* 1 sec) (* 2 sec)) 3)))))
  (testing "a heal while a majority of the nodes are paused is not assessed"
    (let [h (concat (node-fault :pause (* 5 sec) {"n1" :paused "n2" :paused})
                    (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) nil)
                    (timed-write (* 100 sec) (* 101 sec)))
          r (checker/check-progress h 3)]
      (is (= :unknown (:valid? r)))
      (is (= 0 (:heals-assessed r)))))
  (testing "a heal while a minority of the nodes are killed is assessed"
    (let [h (concat (node-fault :kill (* 5 sec) {"n1" :killed})
                    (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) nil)
                    (timed-write (* 100 sec) (* 101 sec)))
          r (checker/check-progress h 3)]
      (is (false? (:valid? r)))
      (is (= 1 (:heals-assessed r)))))
  (testing "a heal after the paused nodes resumed is assessed"
    (let [h (concat (node-fault :pause (* 5 sec) {"n1" :paused "n2" :paused})
                    (node-fault :resume (* 8 sec) {"n1" :resumed "n2" :resumed})
                    (nemesis-heal :stop-partition (* 10 sec))
                    (timed-write (* 15 sec) nil)
                    (timed-write (* 100 sec) (* 101 sec)))
          r (checker/check-progress h 3)]
      (is (false? (:valid? r)))
      (is (= 1 (:heals-assessed r))))))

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
