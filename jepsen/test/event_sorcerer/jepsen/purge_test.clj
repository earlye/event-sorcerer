(ns event-sorcerer.jepsen.purge-test
  "Tests of the chain that event-sorcerer.jepsen.purge writes and of the request that it publishes,
  with the client's write path replaced by a fake. Run them with `lein test` in jepsen/."
  (:require [cheshire.core :as json]
            [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.client :as client]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.purge :as purge]))

(deftest cycle-faults-follow-the-faults-option
  (is (= [:none :kill-leader :pause-leader :partition-leader :lag-follower :restart-all]
         (purge/cycle-faults #{:partition :kill :pause :clock})))
  (is (= [:none :kill-leader :restart-all] (purge/cycle-faults #{:kill})))
  (is (= [:none :pause-leader :lag-follower] (purge/cycle-faults [:pause :bridge])))
  (is (= [:none] (purge/cycle-faults #{:clock}))))

(defn fake-write
  "A stand-in for client/write! that records each published value in `calls` and completes it as
  `(type-of n value)`, where n counts from 0."
  [calls type-of]
  (fn [_test op _node]
    (let [n (count @calls)]
      (swap! calls conj (:value op))
      (assoc op :type (type-of n (:value op))))))

(deftest a-chain-links-each-member-to-an-acknowledged-event
  (let [calls (atom [])]
    (with-redefs [client/write! (fake-write calls (fn [_ _] :ok))]
      (let [chain (purge/build-chain! {} "n1" 6)
            [root & more] @calls
            members (take 6 more)
            decoys  (drop 6 more)
            known   (atom #{(:id root)})]
        (is (:root-acked? chain))
        (is (= (:id root) (:root chain)))
        (is (= 10 (count @calls)))
        (is (= 10 (count (:attempted chain))))
        (is (= 7 (count (:members-acked chain))))
        (is (= 3 (count (:decoys-acked chain))))
        (is (every? #(= config/chain-topic (:topic %)) @calls))
        (is (every? #(= purge/chain-kind (:kind %)) @calls))
        (is (nil? (:links root)))
        (testing "every member links under the chain's key to a member written before it"
          (doseq [m members]
            (is (contains? @known (get (:links m) config/chain-link)) (pr-str m))
            (swap! known conj (:id m))))
        (testing "the decoys link where a purge must not follow"
          (let [[plain audit under] decoys]
            (is (nil? (:links plain)))
            (is (= {config/decoy-link (:id root)} (:links audit)))
            (is (= {config/chain-link (:id plain)} (:links under)))))))))

(deftest an-unacknowledged-write-is-never-a-link-target
  (let [calls  (atom [])
        failed (atom #{})]
    (with-redefs [client/write! (fake-write calls
                                            (fn [n value]
                                              (if (and (pos? n) (odd? n))
                                                (do (swap! failed conj (:id value)) :info)
                                                :ok)))]
      (let [chain (purge/build-chain! {} "n1" 8)]
        (is (:root-acked? chain))
        (is (seq @failed))
        (is (empty? (filter @failed (:members-acked chain))))
        (is (empty? (filter @failed (:decoys-acked chain))))
        (is (every? (set (:attempted chain)) (:members-acked chain)))
        (is (empty? (for [v @calls
                          :let [target (get (:links v) config/chain-link)]
                          :when (and target (@failed target))]
                      v)))))))

(deftest a-chain-whose-root-was-not-acknowledged-writes-nothing-else
  (let [calls (atom [])]
    (with-redefs [client/write! (fake-write calls (fn [_ _] :fail))]
      (let [chain (purge/build-chain! {} "n1" 6)]
        (is (false? (:root-acked? chain)))
        (is (= 1 (count @calls)))
        (is (= [(:root chain)] (:attempted chain)))
        (is (empty? (:members-acked chain)))))))

(deftest a-decoy-under-a-failed-plain-decoy-is-not-written
  (let [calls (atom [])]
    ;; Only the plain decoy has no links among the writes after the root.
    (with-redefs [client/write! (fake-write calls
                                            (fn [n value]
                                              (if (and (pos? n) (nil? (:links value))) :fail :ok)))]
      (let [chain (purge/build-chain! {} "n1" 2)]
        (is (= 5 (count @calls)) "the root, two members, the plain decoy and the audit decoy")
        (is (= 5 (count (:attempted chain))))
        (is (= 1 (count (:decoys-acked chain))) "only the audit decoy was acknowledged")))))

(deftest the-purge-request-names-the-root-and-the-chain-key
  (doseq [[type outcome] [[:ok :acked] [:info :indeterminate] [:fail :failed]]]
    (let [calls (atom [])]
      (with-redefs [client/write! (fake-write calls (fn [_ _] type))]
        (let [request (purge/request-purge! {} "n1" "root-id")
              value   (first @calls)]
          (is (= outcome (:outcome request)))
          (is (= (:id value) (:id request)))
          (is (= config/evict-topic (:topic value)))
          (is (= "events.evict_immediately" (:kind value)))
          (is (= "application/json" (:content-type value)))
          (is (= {"start_of_chain" "root-id" "events_caused_via_link" config/chain-link}
                 (json/parse-string (:body value)))))))))

(deftest a-chain-reports-each-id-to-the-attempted-atom-before-it-writes-it
  (let [calls      (atom [])
        attempted* (atom [])]
    (with-redefs [client/write! (fake-write calls (fn [_ _] :ok))]
      (let [chain (purge/build-chain! {} "n1" 3 attempted*)]
        (is (= (:attempted chain) @attempted*))
        (is (= 7 (count @attempted*)))))))

(defn- note! [calls & event] (swap! calls conj (vec event)))

(defn run-stubbed
  "Runs `purge/run-cycle!` for `fault` with every effect replaced by a recorder that adds
  [tag & args] to the atom `calls`, and returns the cycle's result. `opts` may hold :outcome, the
  outcome of the purge request (default :acked), and :inject, :build, :heal or :restart, a
  replacement for the stub of `inject!`, `build-chain!`, `heal!` or `restart-all!`. The nodes are n1, n2 and n3. The fake `inject!` of a
  fault that has something to heal hits n1."
  [calls fault {:keys [outcome inject build heal restart] :or {outcome :acked}}]
  (with-redefs [purge/inject!          (or inject
                                           (fn [_ f]
                                             (note! calls :inject f)
                                             (when-not (#{:none :restart-all} f)
                                               {:fault f :node "n1"})))
                purge/heal!            (or heal (fn [_ s] (note! calls :heal (:fault s))))
                purge/build-chain!     (or build
                                           (fn [_ node _ _]
                                             (note! calls :build node)
                                             {:root "root" :root-acked? true :attempted ["root"]
                                              :members-acked ["root"] :decoys-acked []}))
                purge/request-purge!   (fn [_ node _]
                                         (note! calls :request node)
                                         {:id "req" :outcome outcome})
                purge/await-completion! (fn [_ nodes _]
                                          (note! calls :await (set nodes))
                                          {:node "n2" :deleted 1})
                purge/restart-all!     (or restart (fn [_] (note! calls :restart)))
                config/sleep!          (fn [ms] (note! calls :sleep ms))]
    (purge/run-cycle! {:nodes ["n1" "n2" "n3"]} fault {:chain-length 3})))

(deftest a-cycle-puts-the-fault-in-place-after-the-request-and-heals-before-it-waits
  (let [hold [:build :request :inject :sleep :heal :await]]
    (doseq [[fault order] [[:none             [:build :request :inject :await]]
                           [:kill-leader      hold]
                           [:pause-leader     hold]
                           [:partition-leader hold]
                           [:lag-follower     [:inject :build :request :await :heal :await]]
                           [:restart-all      [:build :request :inject :await :restart]]]]
      (let [calls  (atom [])
            result (run-stubbed calls fault {})]
        (is (= order (mapv first @calls)) (str fault))
        (is (nil? (:error result)) (str fault))
        (is (= {:node "n2" :deleted 1} (:completion result)) (str fault))
        (is (= :acked (get-in result [:request :outcome])) (str fault))
        (is (= (= :restart-all fault) (boolean (:restarted-all? result))) (str fault))))))

(deftest a-cycle-holds-the-fault-for-the-hold-time
  (let [calls (atom [])]
    (run-stubbed calls :kill-leader {})
    (is (some #{[:sleep purge/hold-ms]} @calls))))

(deftest a-lagging-follower-is-left-out-of-the-first-completion-poll
  (let [calls  (atom [])
        result (run-stubbed calls :lag-follower {})
        awaits (filter #(= :await (first %)) @calls)]
    (is (= [#{"n2" "n3"} #{"n1" "n2" "n3"}] (map second awaits)))
    (is (true? (:completed-while-lagging? result)))
    (is (= "n1" (:fault-node result)))
    (testing "the chain and the request go to a node that is not lagging"
      (is (every? #{"n2" "n3"}
                  (for [[tag node] @calls :when (#{:build :request} tag)] node))))))

(deftest a-request-that-was-not-acknowledged-has-no-fault-and-no-wait
  (doseq [[fault outcome order] [[:kill-leader  :indeterminate [:build :request]]
                                 [:restart-all  :failed        [:build :request]]
                                 [:lag-follower :failed        [:inject :build :request :heal]]]]
    (let [calls  (atom [])
          result (run-stubbed calls fault {:outcome outcome})]
      (is (= order (mapv first @calls)) (str fault))
      (is (not (contains? result :completion)) (str fault))
      (is (not (contains? result :restarted-all?)) (str fault))
      (is (nil? (:error result)) (str fault)))))

(deftest a-throwing-inject-is-recorded-as-an-error-and-keeps-the-chain
  (let [calls  (atom [])
        result (run-stubbed calls :kill-leader
                            {:inject (fn [_ _] (note! calls :inject) (throw (ex-info "boom" {})))})]
    (is (re-find #"boom" (:error result)))
    (is (= "root" (get-in result [:chain :root])))
    (is (= :acked (get-in result [:request :outcome])))
    (is (not (contains? result :completion)))
    (is (= [:build :request :inject] (mapv first @calls)) "nothing was put in place to heal")))

(deftest a-throwing-build-still-heals-the-fault-that-was-already-in-place
  (let [calls  (atom [])
        result (run-stubbed calls :lag-follower
                            {:build (fn [_ _ _ _] (note! calls :build) (throw (ex-info "disk" {})))})]
    (is (re-find #"disk" (:error result)))
    (is (= [:inject :build :heal] (mapv first @calls)))
    (is (= [:heal :lag-follower] (last @calls)))))

(deftest a-heal-that-throws-is-tried-again-after-the-cycle
  (let [calls  (atom [])
        heals  (atom 0)
        result (run-stubbed calls :pause-leader
                            {:heal (fn [_ s]
                                     (note! calls :heal (:fault s))
                                     (when (= 1 (swap! heals inc)) (throw (ex-info "stuck" {}))))})]
    (is (re-find #"stuck" (:error result)))
    (is (= 2 (count (filter #(= :heal (first %)) @calls))))
    (is (not (contains? result :heal-error)) "the second heal succeeded")))

(deftest a-heal-that-fails-twice-is-recorded
  (let [calls  (atom [])
        result (run-stubbed calls :pause-leader
                            {:heal (fn [_ _] (note! calls :heal) (throw (ex-info "stuck" {})))})]
    (is (re-find #"stuck" (:heal-error result)))))

(deftest a-throwing-restart-all-is-recorded-and-the-nodes-are-not-marked-restarted
  (let [calls  (atom [])
        result (run-stubbed calls :restart-all
                            {:restart (fn [_] (note! calls :restart) (throw (ex-info "no leader" {})))})]
    (is (re-find #"no leader" (:error result)))
    (is (not (contains? result :restarted-all?)))))

(deftest a-build-that-throws-part-way-leaves-its-ids-in-the-cycle
  (let [calls  (atom [])
        result (run-stubbed calls :none
                            {:build (fn [_ _ _ attempted*]
                                      (swap! attempted* conj "a" "b")
                                      (throw (ex-info "late" {})))})]
    (is (re-find #"late" (:error result)))
    (is (= ["a" "b"] (get-in result [:chain :attempted])))
    (is (false? (get-in result [:chain :root-acked?])))
    (is (empty? (get-in result [:chain :members-acked])))
    (is (not (contains? result :request)))))

(deftest the-generator-runs-the-cycles-in-fault-order
  (let [faults #{:partition :kill :pause}
        cycles (filter #(= :purge-cycle (:f %)) (purge/cycle-ops faults))]
    (is (= (purge/cycle-faults faults) (mapv :value cycles)))
    (is (every? #(= :info (:type %)) cycles))
    (is (= 2 (count (purge/generator {:faults faults}))) "a warm-up pause, then the cycles")))
