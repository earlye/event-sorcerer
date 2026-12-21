(ns event-sorcerer.jepsen.membership-scenarios-test
  "The scenario functions of event-sorcerer.jepsen.membership and the learner probe, with the
  HTTP calls, the metrics polls and the node processes replaced. The tests check the steps that
  the scenarios record, because the checker reads those."
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.client :as es-client]
            [event-sorcerer.jepsen.db :as es-db]
            [event-sorcerer.jepsen.membership :as m]
            [event-sorcerer.jepsen.membership-checker :as mc]
            [event-sorcerer.jepsen.membership-checker-test :as mct]
            [event-sorcerer.jepsen.membership-nemesis :as mn]
            [event-sorcerer.jepsen.membership-test :as mt]
            [jepsen.control :as c]
            [jepsen.nemesis :as n]
            [jepsen.net :as net]
            [jepsen.util :as util]))

(def five {:nodes ["n1" "n2" "n3" "n4" "n5"]})

(def hosts mt/hosts)

(def v-abc {:leader "n1" :voters #{"a" "b" "c"} :nodes hosts})
(def v-abcd {:leader "n1" :voters #{"a" "b" "c" "d"} :nodes hosts})
(def v-none {:leader nil :voters #{} :nodes {}})

(defn answers
  "A function that returns each of `vs` in turn, and the last one for every call after that."
  [& vs]
  (let [q (atom vs)]
    (fn [& _]
      (let [v (first @q)]
        (when (next @q) (swap! q rest))
        v))))

(defn with-node-env
  "Calls `(f calls)` with the node-level effects replaced. `calls` is an atom of what was done:
  [:flags node f & args], [:on-nodes nodes] and [:await-id node]. `flags` is what
  `es-db/node-flags` returns. An await-id answers \"e\"."
  [flags f]
  (let [calls (atom [])]
    (with-redefs [es-db/update-flags! (fn [_ node g & args]
                                        (swap! calls conj (into [:flags node g] args))
                                        nil)
                  es-db/node-flags    (fn [_ _] flags)
                  es-db/await-id!     (fn [node _]
                                        (swap! calls conj [:await-id node])
                                        "e")
                  c/on-nodes          (fn [_ nodes _]
                                        (swap! calls conj [:on-nodes (vec nodes)])
                                        nil)]
      (f calls))))

(defn- ok [body] {:status 200 :body body})

(defn- hosts-of-ids [ids] (set (map hosts ids)))

;; ---------------------------------------------------------------------------------------------
;; promote-then-remove!

(defn run-promote-then-remove
  "Runs promote-then-remove! with the views `v1` then `v2`. Returns the steps, the urls that were
  posted to, the [host peers] pairs that were recycled and the number of peer syncs."
  [opts v1 v2 responses]
  (let [acc      (atom [])
        recycled (atom [])
        synced   (atom 0)
        [_ urls] (mt/stub-posts
                  {} responses
                  (fn []
                    (with-redefs [m/current-view (answers v1 v2)
                                  m/recycle!     (fn [_ _ host peers]
                                                   (swap! recycled conj [host (set peers)]))
                                  m/sync-peers!  (fn [_] (swap! synced inc))]
                      (m/promote-then-remove! five acc opts))))]
    {:steps @acc :urls urls :recycled @recycled :synced @synced}))

(def promote-ok (ok "[\"a\",\"b\",\"c\",\"d\"]"))
(def removal-ok (ok "[\"a\",\"c\",\"d\"]"))

(deftest promote-then-remove-test
  (testing "a follower is removed, and the steps carry the voter sets that the checker reads"
    (let [{:keys [steps recycled synced]}
          (run-promote-then-remove {:spare "n4" :spare-id "d" :victim :follower}
                                   v-abc v-abcd [promote-ok removal-ok])]
      (is (= [:promote :remove-voters] (map :action steps)))
      (let [[promote removal] steps
            tid               (first (:ids removal))]
        (is (= #{"d"} (:ids promote)))
        (is (= #{"a" "b" "c"} (:voters-before promote)))
        (is (= #{"a" "b" "c" "d"} (:voters-intended promote)))
        (is (contains? #{"b" "c"} tid) "neither the leader nor the spare")
        (is (= #{"a" "b" "c" "d"} (:voters-before removal)))
        (is (= (disj #{"a" "b" "c" "d"} tid) (:voters-intended removal)))
        (is (= [[(hosts tid) (disj (hosts-of-ids #{"a" "b" "c" "d"}) (hosts tid))]] recycled)))
      (is (= 1 synced))))
  (testing "the leader can be the victim"
    (let [{:keys [steps recycled]}
          (run-promote-then-remove {:spare "n4" :spare-id "d" :victim :leader}
                                   v-abc v-abcd [promote-ok removal-ok])]
      (is (= #{"a"} (:ids (second steps))))
      (is (= #{"b" "c" "d"} (:voters-intended (second steps))))
      (is (= [["n1" #{"n2" "n3" "n4"}]] recycled))))
  (testing "the spare can be the victim"
    (let [{:keys [steps recycled]}
          (run-promote-then-remove {:spare "n4" :spare-id "d" :victim :spare}
                                   v-abc v-abcd [promote-ok removal-ok])]
      (is (= #{"d"} (:ids (second steps))))
      (is (= #{"a" "b" "c"} (:voters-intended (second steps))))
      (is (= [["n4" #{"n1" "n2" "n3"}]] recycled))))
  (testing "a refused promote sends no removal and recycles nothing"
    (let [{:keys [steps urls recycled]}
          (run-promote-then-remove {:spare "n4" :spare-id "d" :victim :follower}
                                   v-abc v-abcd [{:status 400 :body "no"}])]
      (is (= [:promote] (map :action steps)))
      (is (= :fail (:outcome (first steps))))
      (is (= 1 (count urls)))
      (is (empty? recycled))))
  (testing "no leader skips the scenario and sends nothing"
    (let [{:keys [steps urls]}
          (run-promote-then-remove {:spare "n4" :spare-id "d" :victim :follower}
                                   v-none v-none [promote-ok])]
      (is (= [:skip] (map :action steps)))
      (is (empty? urls)))))

;; ---------------------------------------------------------------------------------------------
;; wipe-rejoin!

(defn run-wipe-rejoin
  "Runs wipe-rejoin! with the view v-abc. Returns the steps, the urls that were posted to, the
  hosts whose hold was released, the [host new-id] pairs that were awaited and the node-level calls."
  [responses]
  (let [acc      (atom [])
        released (atom [])
        awaited  (atom [])
        calls    (atom nil)
        [_ urls] (with-node-env
                   {:hold? true}
                   (fn [cs]
                     (reset! calls cs)
                     (mt/stub-posts
                      {} responses
                      (fn []
                        (with-redefs [m/current-view       (answers v-abc)
                                      m/sync-peers!        (fn [_] nil)
                                      m/release-hold!      (fn [_ h] (swap! released conj h))
                                      m/await-convergence! (fn [_ _ host id _]
                                                             (swap! awaited conj [host id]))]
                          (m/wipe-rejoin! five acc))))))]
    {:steps @acc :urls urls :released @released :awaited @awaited :calls @@calls}))

(deftest wipe-rejoin-test
  (testing "the old id is removed, then the new id is added and promoted"
    (let [{:keys [steps released awaited calls]}
          (run-wipe-rejoin [(ok "[\"a\",\"c\"]") (ok "[]") (ok "[\"a\",\"c\",\"e\"]")])
          old-id  (first (:ids (first steps)))
          victim  (hosts old-id)
          without (disj #{"a" "b" "c"} old-id)]
      (is (contains? #{"b" "c"} old-id) "a follower")
      (is (= [:remove-voters :add-learner :promote :rejoin] (map :action steps)))
      (is (= {:voters-before #{"a" "b" "c"} :voters-intended without}
             (select-keys (nth steps 0) [:voters-before :voters-intended])))
      (is (= {:ids #{"e"} :voters-before without :voters-intended without}
             (select-keys (nth steps 1) [:ids :voters-before :voters-intended])))
      (is (= {:ids #{"e"} :voters-before without :voters-intended (conj without "e")}
             (select-keys (nth steps 2) [:ids :voters-before :voters-intended])))
      (is (= {:node victim :old-id old-id :new-id "e" :outcome :ok}
             (select-keys (nth steps 3) [:node :old-id :new-id :outcome])))
      (is (= [[victim "e"]] awaited))
      (is (= [victim] released) "the hold is released at the end, whatever happened")
      (is (some #{[:flags victim assoc :hold? true :bootstrap? false]} calls))))
  (testing "a refused removal is tried again"
    (let [{:keys [steps]} (run-wipe-rejoin [{:status 400 :body "no"} (ok "[\"a\",\"c\"]")
                                            (ok "[]") (ok "[\"a\",\"c\",\"e\"]")])]
      (is (= [:remove-voters :remove-voters :add-learner :promote :rejoin] (map :action steps)))
      (is (= [:fail :ok] (map :outcome (take 2 steps))))))
  (testing "three refused removals abandon the rejoin, and the hold is still released"
    (let [{:keys [steps urls released awaited]} (run-wipe-rejoin [{:status 400 :body "no"}])
          old-id (first (:ids (first steps)))]
      (is (= [:remove-voters :remove-voters :remove-voters :abandon-rejoin] (map :action steps)))
      (is (= 3 (count urls)) "no add-learner is sent")
      (is (= {:node (hosts old-id) :old-id old-id :outcome :info}
             (select-keys (last steps) [:node :old-id :outcome])))
      (is (= [(hosts old-id)] released))
      (is (empty? awaited))))
  (testing "no follower to wipe skips the scenario"
    (let [acc (atom [])
          [_ urls] (mt/stub-posts {} [(ok "[]")]
                                  #(with-redefs [m/current-view (answers v-none)]
                                     (m/wipe-rejoin! five acc)))]
      (is (= [:skip] (map :action @acc)))
      (is (empty? urls)))))

;; ---------------------------------------------------------------------------------------------
;; recycle!, release-hold!, await-convergence!, init-again!

(deftest recycle-test
  (testing "the node is wiped, restarted under a new id, and the hold is released"
    (let [acc      (atom [])
          released (atom [])]
      (with-node-env
        {:hold? true}
        (fn [calls]
          (with-redefs [m/release-hold! (fn [_ h] (swap! released conj h))]
            (util/with-relative-time (m/recycle! five acc "n2" ["n1" "n3"])))
          (is (= [{:action :recycle :node "n2" :new-id "e" :outcome :ok}]
                 (map #(select-keys % [:action :node :new-id :outcome]) @acc)))
          (is (some #{[:flags "n1" assoc :peers ["n3"]]} @calls) "peers are the other voters")
          (is (= ["n2"] @released))))))
  (testing "a restart that throws still releases the hold, and the exception is not lost"
    (let [acc      (atom [])
          released (atom [])]
      (with-node-env
        {:hold? true}
        (fn [_]
          (with-redefs [es-db/await-id!  (fn [_ _] (throw (ex-info "no id" {})))
                        m/release-hold! (fn [_ h] (swap! released conj h))]
            (is (thrown? clojure.lang.ExceptionInfo
                         (util/with-relative-time (m/recycle! five acc "n2" ["n1" "n3"]))))
            (is (empty? @acc))
            (is (= ["n2"] @released)))))))
  (testing "a release that fails is logged and does not throw"
    (let [acc (atom [])]
      (with-node-env
        {:hold? true}
        (fn [_]
          (with-redefs [m/release-hold! (fn [_ _] (throw (ex-info "ssh failed" {})))]
            (util/with-relative-time (m/recycle! five acc "n2" ["n1" "n3"]))
            (is (= [:recycle] (map :action @acc)))))))))

(deftest release-hold-test
  (testing "a node that is still held is released and started"
    (with-node-env
      {:hold? true}
      (fn [calls]
        (m/release-hold! five "n2")
        (is (= [[:flags "n2" assoc :hold? false] [:on-nodes ["n2"]]] @calls)))))
  (testing "a node that is not held is left alone"
    (with-node-env
      {:hold? false}
      (fn [calls]
        (m/release-hold! five "n2")
        (is (empty? @calls))))))

(deftest await-convergence-test
  (let [lead   (mt/raw-metrics "a" "Leader" 3 "a" [["a" "b" "c" "d"]] hosts)
        mine   (fn [config] (mt/raw-metrics "d" "Follower" 3 "a" [config] hosts))
        run    (fn [config timeout-ms]
                 (let [acc (atom [])]
                   (with-redefs [m/poll-nodes (fn [_] (mt/polls "n1" lead "n4" (mine config)))]
                     (util/with-relative-time (m/await-convergence! five acc "n4" "d" timeout-ms)))
                   (first @acc)))]
    (testing "the node that reports the leader's voter set, with its new id inside, converged"
      (let [s (run ["a" "b" "c" "d"] 1000)]
        (is (true? (:converged? s)))
        (is (= :ok (:outcome s)))))
    (testing "a node that still reports the old set did not converge before the timeout"
      (let [s (run ["a" "b" "c"] -1)]
        (is (false? (:converged? s)))
        (is (= :info (:outcome s)))))))

(deftest init-again-test
  (testing "the request goes to a voter, on the init route, and the answer is recorded"
    (let [acc      (atom [])
          [_ urls] (mt/stub-posts {} [(ok "{\"initialized\":false}")]
                                  #(with-redefs [m/current-view (answers v-abc)]
                                     (m/init-again! five acc)))
          s        (first @acc)]
      (is (= :init (:action s)))
      (is (= :ok (:outcome s)))
      (is (false? (:initialized s)))
      (is (contains? #{"n1" "n2" "n3"} (:host s)))
      (is (= [(mt/url-of (:host s) (m/admin-route "init"))] urls))))
  (testing "no voter answering skips the scenario"
    (let [acc      (atom [])
          [_ urls] (mt/stub-posts {} [(ok "{}")]
                                  #(with-redefs [m/current-view (answers v-none)]
                                     (m/init-again! five acc)))]
      (is (= [:skip] (map :action @acc)))
      (is (empty? urls)))))

;; ---------------------------------------------------------------------------------------------
;; The nemesis and the learner probe

(deftest invoke-keeps-partial-steps-test
  (testing "a scenario that throws after recording a step completes with the step and the error"
    (with-redefs [m/run-scenario! (fn [_ acc _]
                                    (swap! acc conj {:action :promote :outcome :ok})
                                    (throw (ex-info "boom" {})))]
      (let [op (n/invoke! (mn/nemesis) {} {:f :membership :value :rotate-leader})]
        (is (= [{:action :promote :outcome :ok}] (:steps op)))
        (is (re-find #"boom" (:error op))))))
  (testing "a scenario that finishes completes with its steps and no error"
    (with-redefs [m/run-scenario! (fn [_ acc _] (swap! acc conj {:action :skip}))]
      (let [op (n/invoke! (mn/nemesis) {} {:f :membership :value :init-again})]
        (is (= [{:action :skip}] (:steps op)))
        (is (not (contains? op :error)))))))

(def probe-polls
  (mt/polls "n1" (mt/raw-metrics "a" "Leader" 3 "a" [["a" "b" "c"]] hosts)
            "n2" (mt/raw-metrics "b" "Follower" 3 "a" [["a" "b" "c"]] hosts)
            "n3" (mt/raw-metrics "c" "Follower" 3 "a" [["a" "b" "c"]] hosts)
            "n4" (mt/raw-metrics "d" "Learner" 0 nil [[]] {})))

(defn run-probe
  "Runs the learner probe against `probe-polls`. `publish` answers a write to a host. Returns the
  steps and the opts that promote-then-remove! got."
  [responses publish]
  (let [acc      (atom [])
        promoted (atom [])]
    (with-redefs [mn/probe-wait-ms -1
                  es-client/publish (fn [host _ id] (publish host id))
                  net/drop-all!     (fn [& _] nil)
                  net/heal!         (fn [& _] nil)
                  m/promote-then-remove! (fn [_ _ opts] (swap! promoted conj opts))]
      (mt/stub-posts probe-polls responses #(mn/learner-probe! five acc)))
    {:steps @acc :promoted @promoted}))

(deftest learner-probe-test
  (testing "a control write through the leader, and refused writes on the partitioned side"
    (let [leader-writes (atom 0)
          {:keys [steps promoted]}
          (run-probe [(ok "[]")]
                     (fn [host _]
                       (if (and (= "n1" host) (= 1 (swap! leader-writes inc)))
                         (ok "es-outcome: applied")
                         {:status 503 :body ""})))
          probe (second steps)]
      (is (= [:add-learner :learner-probe] (map :action steps)))
      (is (= :acked (get-in probe [:control :result])) "the first write to the leader")
      (is (= [:refused :refused :refused :refused] (map :result (:writes probe))))
      (is (= #{} (:acked probe)))
      (is (= 5 (count (:probe-ids probe))) "the control write counts as attempted")
      (is (true? (:valid? (mc/check-probe steps))))
      (is (= [{:spare "n4" :spare-id "d" :victim :spare}] promoted))))
  (testing "a control write that is not acknowledged leaves the probe unknown"
    (let [{:keys [steps]} (run-probe [(ok "[]")] (fn [_ _] {:status 503 :body ""}))]
      (is (= :unknown (:valid? (mc/check-probe steps))))))
  (testing "no learner could be added records a skip and no probe step"
    (let [{:keys [steps promoted]} (run-probe [{:status 400 :body "no"}] (fn [_ _] nil))]
      (is (= [:add-learner :skip] (map :action steps)))
      (is (empty? promoted)))))

(deftest producer-steps-feed-the-checker-test
  (testing "steps from run-step! give real verdicts in the learner, init and metrics checks"
    (let [clock  (atom 0)
          acc    (atom [])
          abc    mct/abc
          abcd   mct/abcd]
      (mt/stub-posts
       {} [(ok "[]") (ok "[\"a\",\"b\",\"c\",\"d\"]") (ok "{\"initialized\":false}")]
       (fn []
         (with-redefs [m/now-ns (fn [] (swap! clock + (* 4 mc/sec)))]
           (m/run-step! acc :add-learner mt/cands (m/admin-route "add-learner")
                        {:id "d" :base_url "http://n4"}
                        {:ids #{"d"} :host "n4" :voters-before abc :voters-intended abc})
           (m/run-step! acc :promote mt/cands (m/admin-route "promote-learners") ["d"]
                        {:ids #{"d"} :host "n4" :voters-before abc :voters-intended abcd})
           (m/run-step! acc :init ["n1"] (m/admin-route "init") [] {:host "n1"}))))
      (let [history [(mct/poll 1 mct/steady)
                     (mct/poll 10 mct/steady)
                     (mct/nemesis-op 25 :membership @acc)
                     (mct/poll 20 {"n1" (mct/entry "a" "Leader" 2 [abcd])})
                     (mct/poll 40 {"n1" (mct/entry "a" "Leader" 2 [abcd])})]
            ps      (mc/polls history)
            ss      (mc/steps history)]
        (is (= [:add-learner :promote :init] (map :action ss)))
        (is (true? (:valid? (mc/check-learners ps ss))))
        (is (= 1 (:polls-in-window (mc/check-learners ps ss))))
        (is (true? (:valid? (mc/check-init ss))))
        (let [r (mc/check-metrics ps ss)]
          (is (true? (:valid? r)))
          (is (= 1 (:windows-assessed r))))))))
