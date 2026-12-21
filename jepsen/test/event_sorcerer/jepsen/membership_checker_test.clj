(ns event-sorcerer.jepsen.membership-checker-test
  (:require [clojure.test :refer [deftest is testing]]
            [event-sorcerer.jepsen.membership-checker :as mc]))

(def sec mc/sec)

(def hosts {"a" "n1" "b" "n2" "c" "n3" "d" "n4"})

(defn entry
  "One host's reduced metrics."
  [id state term configs]
  {:id id :state state :term term :configs configs :nodes hosts})

(defn poll
  "A completed poll at `t` seconds. `entries` maps host to an entry."
  [t entries]
  {:process 3 :type :ok :f :metrics :time (* t sec) :value entries})

(defn nemesis-op
  "A completed membership nemesis op that finished at `t` seconds with `steps`."
  [t f steps]
  {:process :nemesis :type :info :f f :time (* t sec) :steps steps})

(defn step
  "A step from `start` to `end` seconds."
  [action outcome start end & {:as more}]
  (merge {:action action :outcome outcome :start-ns (* start sec) :end-ns (* end sec)} more))

(def abc #{"a" "b" "c"})
(def abcd #{"a" "b" "c" "d"})
(def abd #{"a" "b" "d"})

(def steady
  {"n1" (entry "a" "Leader" 2 [abc])
   "n2" (entry "b" "Follower" 2 [abc])
   "n3" (entry "c" "Follower" 2 [abc])})

(deftest check-leaders-test
  (testing "one leader per term, even if the leader changes"
    (is (true? (:valid? (mc/check-leaders
                         [(poll 1 {"n1" (entry "a" "Leader" 2 [abc])})
                          (poll 9 {"n2" (entry "b" "Leader" 3 [abc])
                                   "n1" (entry "a" "Follower" 3 [abc])})])))))
  (testing "two nodes that report Leader in one term, in different polls, are a split brain"
    (let [r (mc/check-leaders
             [(poll 1 {"n1" (entry "a" "Leader" 2 [abc])})
              (poll 9 {"n2" (entry "b" "Leader" 2 [abc])})])]
      (is (false? (:valid? r)))
      (is (= {2 #{"a" "b"}} (:terms-with-two-leaders r)))))
  (testing "a node that leads twice in the same term is not a split brain"
    (is (true? (:valid? (mc/check-leaders [(poll 1 {"n1" (entry "a" "Leader" 2 [abc])})
                                           (poll 2 {"n1" (entry "a" "Leader" 2 [abc])})])))))
  (testing "no polls is unknown"
    (is (= :unknown (:valid? (mc/check-leaders [])))))
  (testing "polls that never show a Leader are unknown"
    (is (= :unknown (:valid? (mc/check-leaders [(poll 1 {"n2" (entry "b" "Follower" 2 [abc])})]))))))

(def add-d (step :add-learner :ok 10 12 :ids #{"d"} :voters-before abc :voters-intended abc))
(def promote-d (step :promote :ok 20 22 :ids #{"d"} :voters-before abc
                     :voters-intended abcd :voters-after abcd))

(deftest check-learners-test
  (testing "a learner in a config only after its promote started is valid"
    (is (true? (:valid? (mc/check-learners
                         [(poll 15 {"n1" (entry "a" "Leader" 2 [abc])})
                          (poll 21 {"n1" (entry "a" "Leader" 2 [abcd])})]
                         [add-d promote-d])))))
  (testing "a learner in a config before any promote is a violation, in a joint config too"
    (doseq [configs [[abcd] [abc abcd]]]
      (let [r (mc/check-learners [(poll 15 {"n1" (entry "a" "Leader" 2 configs)})]
                                 [add-d promote-d])]
        (is (false? (:valid? r)))
        (is (= "d" (:learner (first (:learner-in-voters r))))))))
  (testing "an id that was a voter before the add is not a learner"
    (is (not (false? (:valid? (mc/check-learners
                               [(poll 15 {"n1" (entry "a" "Leader" 2 [abcd])})]
                               [(step :add-learner :ok 10 12 :ids #{"d"}
                                      :voters-before abcd :voters-intended abcd)]))))))
  (testing "no learner was added is unknown"
    (is (= :unknown (:valid? (mc/check-learners [(poll 1 steady)] []))))))

(deftest check-metrics-test
  (testing "an acknowledged change that the metrics show, and no other membership, is valid"
    (let [r (mc/check-metrics
             [(poll 1 steady)
              (poll 25 {"n1" (entry "a" "Leader" 2 [abcd])})
              (poll 40 {"n1" (entry "a" "Leader" 2 [abcd])})]
             [add-d promote-d])]
      (is (true? (:valid? r)))
      (is (= 1 (:windows-assessed r)))))
  (testing "a follower that still shows the old set is not a mismatch"
    (is (true? (:valid? (mc/check-metrics
                         [(poll 1 steady)
                          (poll 30 {"n1" (entry "a" "Leader" 2 [abcd])
                                    "n2" (entry "b" "Follower" 2 [abc])})]
                         [add-d promote-d])))))
  (testing "a joint config whose parts are both accepted is valid"
    (is (true? (:valid? (mc/check-metrics
                         [(poll 1 steady)
                          (poll 21 {"n1" (entry "a" "Leader" 2 [abc abcd])})
                          (poll 30 {"n1" (entry "a" "Leader" 2 [abcd])})]
                         [add-d promote-d])))))
  (testing "a set that the test never committed is a mismatch"
    (let [r (mc/check-metrics [(poll 1 steady)
                               (poll 30 {"n1" (entry "a" "Leader" 2 [abd])})]
                              [add-d promote-d])]
      (is (false? (:valid? r)))
      (is (= 1 (count (:matches-no-accepted-set r))))))
  (testing "an acknowledged change that no poll shows within the window never converged"
    (let [r (mc/check-metrics [(poll 1 steady)
                               (poll 30 steady)]
                              [add-d promote-d])]
      (is (false? (:valid? r)))
      (is (= [(vec (sort abcd))] (map :expected (:never-converged r))))))
  (testing "an indeterminate change accepts the old and the new set"
    (let [info (step :promote :info 20 50 :ids #{"d"} :voters-before abc :voters-intended abcd)]
      (doseq [shown [abc abcd]]
        (is (not (false? (:valid? (mc/check-metrics
                                   [(poll 1 steady)
                                    (poll 60 {"n1" (entry "a" "Leader" 2 [shown])})]
                                   [add-d info])))))))
    (let [info (step :promote :info 20 50 :ids #{"d"} :voters-before abc :voters-intended abcd)
          r    (mc/check-metrics [(poll 1 steady)
                                  (poll 60 {"n1" (entry "a" "Leader" 2 [abd])})]
                                 [add-d info])]
      (is (false? (:valid? r)) "a set that is neither the old nor the new one")))
  (testing "a failed change adds no accepted set"
    (let [failed (step :promote :fail 20 22 :ids #{"d"} :voters-before abc :voters-intended abcd)]
      (is (false? (:valid? (mc/check-metrics
                            [(poll 1 steady) (poll 30 {"n1" (entry "a" "Leader" 2 [abcd])})]
                            [add-d failed]))))))
  (testing "a window that is too short is not assessed"
    (let [removal (step :remove-voters :ok 23 25 :ids #{"c"} :voters-before abcd
                        :voters-intended abd :voters-after abd)
          r       (mc/check-metrics [(poll 1 steady)
                                     (poll 21 {"n1" (entry "a" "Leader" 2 [abcd])})
                                     (poll 24 {"n1" (entry "a" "Leader" 2 [abcd])})
                                     (poll 40 {"n1" (entry "a" "Leader" 2 [abd])})]
                                    [add-d promote-d removal])]
      (is (true? (:valid? r)))
      (is (= 1 (:windows-assessed r)) "only the window after the removal")))
  (testing "nothing acknowledged is unknown"
    (is (= :unknown (:valid? (mc/check-metrics [(poll 1 steady)] []))))))

(deftest check-init-test
  (is (true? (:valid? (mc/check-init [(step :init :ok 1 2 :initialized false)]))))
  (is (false? (:valid? (mc/check-init [(step :init :ok 1 2 :initialized true)]))))
  (testing "an init that did not answer says nothing"
    (is (= :unknown (:valid? (mc/check-init [(step :init :info 1 2)]))))))

(deftest check-probe-test
  (let [probe (fn [acked & results]
                (step :learner-probe :ok 1 9 :probe-ids #{"w1" "w2"} :acked acked
                      :control {:id "c1" :result :acked}
                      :writes (map-indexed (fn [i r] {:id (str "w" (inc i)) :result r}) results)))]
    (testing "a control write that was not acknowledged leaves the result unknown"
      (doseq [control [{:id "c1" :result :refused} {:id "c1" :result :error} nil]]
        (is (= :unknown (:valid? (mc/check-probe
                                  [(assoc (probe #{} :refused :refused) :control control)]))))))
    (testing "writes that were refused or got no answer, and none acknowledged, are valid"
      (is (true? (:valid? (mc/check-probe [(probe #{} :refused :no-answer)]))))
      (is (true? (:valid? (mc/check-probe [(probe #{} :no-answer :no-answer)])))))
    (testing "an acknowledged write is a violation"
      (is (false? (:valid? (mc/check-probe [(probe #{"w2"} :refused :acked)])))))
    (testing "writes that only failed in the harness show nothing"
      (is (= :unknown (:valid? (mc/check-probe [(probe #{} :error :error)])))))
    (testing "no probe is unknown"
      (is (= :unknown (:valid? (mc/check-probe [])))))
    (is (= #{"w1" "w2"} (mc/probe-ids [(probe #{} :refused :refused)])))))

(deftest check-learners-windows-test
  (let [failed-promote (step :promote :fail 20 22 :ids #{"d"} :voters-before abc
                             :voters-intended abcd)]
    (testing "a failed promote does not end the window"
      (let [r (mc/check-learners [(poll 25 {"n1" (entry "a" "Leader" 2 [abcd])})]
                                 [add-d failed-promote])]
        (is (false? (:valid? r)))
        (is (= 1 (:polls-in-window r)))))
    (testing "no poll inside any window is unknown"
      (let [r (mc/check-learners [(poll 1 steady)] [add-d promote-d])]
        (is (= :unknown (:valid? r)))
        (is (= 0 (:polls-in-window r)))))
    (testing "a poll in the window that no node answered is not examined"
      (let [r (mc/check-learners [(poll 15 {})
                                  (poll 16 {"n1" (entry "a" "Leader" 2 [])})]
                                 [add-d promote-d])]
        (is (= :unknown (:valid? r)))
        (is (= 0 (:polls-in-window r)))))))

(deftest check-metrics-unassessed-test
  (testing "when every acknowledged change falls in a window that is not assessed, it is unknown"
    (let [first-ack  (step :promote :ok 20 22 :ids #{"d"} :voters-before abc
                           :voters-intended abcd :voters-after abcd)
          second-ack (step :remove-voters :ok 23 25 :ids #{"c"} :voters-before abcd
                           :voters-intended abd :voters-after abd)
          r (mc/check-metrics [(poll 1 steady)
                               (poll 24 {"n1" (entry "a" "Leader" 2 [abcd])})]
                              [first-ack second-ack])]
      (is (= 0 (:windows-assessed r)))
      (is (= :unknown (:valid? r))))))

(deftest check-nemesis-errors-test
  (testing "an operation that threw makes the result unknown"
    (let [r (mc/check-nemesis-errors
             [(assoc (nemesis-op 5 :membership []) :value :rotate-leader :error "boom")])]
      (is (= :unknown (:valid? r)))
      (is (= 1 (:errors r)))))
  (testing "operations without an error are valid"
    (is (true? (:valid? (mc/check-nemesis-errors [(nemesis-op 5 :membership [])]))))))

(deftest check-final-test
  (let [rejoin (step :rejoin :ok 30 50 :node "n3" :old-id "c" :new-id "e")
        remove-c (step :remove-voters :ok 31 33 :ids #{"c"} :voters-before abc
                       :voters-intended #{"a" "b"} :voters-after #{"a" "b"})
        add-e    (step :promote :ok 40 42 :ids #{"e"} :voters-before #{"a" "b"}
                       :voters-intended #{"a" "b" "e"} :voters-after #{"a" "b" "e"})
        steps    [remove-c add-e rejoin]
        nodes    (assoc hosts "e" "n3")
        final    #{"a" "b" "e"}
        e        (fn [id state configs] (assoc (entry id state 4 configs) :nodes nodes))
        history  (fn [last-polls]
                   (concat [(poll 1 steady) (nemesis-op 60 :membership steps)] last-polls))
        converged [(poll 90 {"n1" (e "a" "Leader" [final])
                             "n2" (e "b" "Follower" [final])
                             "n3" (e "e" "Follower" [final])})]]
    (testing "every voter and the rejoined node report the last committed set"
      (let [h (history converged)
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (true? (:valid? r)))
        (is (= ["n1" "n2" "n3"] (:final-voters r)))
        (is (= 1 (:rejoined r)))))
    (testing "a rejoined node that still reports the old membership has not converged"
      (let [h (history [(poll 90 {"n1" (e "a" "Leader" [final])
                                  "n2" (e "b" "Follower" [final])
                                  "n3" (e "e" "Follower" [#{"a" "b"}])})])
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (false? (:valid? r)))
        (is (= ["n3"] (map :node (:voters-not-converged r))))))
    (testing "a rejoined node that is missing from the final polls has not converged"
      (let [h (history [(poll 90 {"n1" (e "a" "Leader" [final])
                                  "n2" (e "b" "Follower" [final])})])
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (false? (:valid? r)))))
    (testing "polls that are not after the last nemesis operation do not count"
      (let [h (history [(poll 30 {"n1" (e "a" "Leader" [final])})])
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (= :unknown (:valid? r)))))
    (testing "a voter that answered only in an earlier final poll is unknown, and is named"
      (let [h (history [(poll 90 {"n1" (e "a" "Leader" [final])
                                  "n2" (e "b" "Follower" [final])
                                  "n3" (e "e" "Follower" [final])})
                        (poll 95 {"n1" (e "a" "Leader" [final])
                                  "n2" (e "b" "Follower" [final])})])
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (= :unknown (:valid? r)))
        (is (= ["n3"] (:voters-silent-in-last-final-poll r)))))
    (testing "a rejoined node that a later remove-voters took out is not checked"
      (let [remove-e (step :remove-voters :ok 52 54 :ids #{"e"} :voters-before final
                           :voters-intended #{"a" "b"} :voters-after #{"a" "b"})
            h (concat [(poll 1 steady)
                       (nemesis-op 60 :membership (conj steps remove-e))]
                      [(poll 90 {"n1" (e "a" "Leader" [#{"a" "b"}])
                                 "n2" (e "b" "Follower" [#{"a" "b"}])})])
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (true? (:valid? r)))
        (is (= 0 (:rejoined r)))))
    (testing "an :info promote after the last acknowledged change accepts the larger set"
      (let [info-promote (step :promote :info 40 42 :ids #{"e"} :voters-before #{"a" "b"}
                               :voters-intended final)
            h (concat [(poll 1 steady)
                       (nemesis-op 60 :membership [remove-c info-promote])]
                      converged)
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (true? (:valid? r)))))
    (testing "a :fail promote after the last acknowledged change does not accept the larger set"
      (let [fail-promote (step :promote :fail 40 42 :ids #{"e"} :voters-before #{"a" "b"}
                               :voters-intended final)
            h (concat [(poll 1 steady)
                       (nemesis-op 60 :membership [remove-c fail-promote])]
                      converged)
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (false? (:valid? r)))))
    (testing "an :info change that came before a later acknowledged change stays accepted"
      (let [info-promote (step :promote :info 20 22 :ids #{"e"} :voters-before abc
                               :voters-intended final)
            h (concat [(poll 1 steady)
                       (nemesis-op 60 :membership [info-promote remove-c])]
                      converged)
            r (mc/check-final h (mc/polls h) (mc/steps h))]
        (is (true? (:valid? r)))))
    (testing "final member hosts come from the last leader report"
      (is (= ["n1" "n2" "n3"] (mc/final-member-hosts ["n1" "n2" "n3" "n4" "n5"] (history converged))))
      (is (= ["n1" "n2" "n3"] (mc/final-member-hosts ["n1" "n2" "n3"] []))))
    (testing "voter ids that resolve to no host give no hosts, and only some give all nodes"
      (let [all ["n1" "n2" "n3"]]
        (is (= [] (mc/final-member-hosts
                   all [(poll 1 {"n1" (entry "a" "Leader" 2 [#{"x" "y"}])})])))
        (is (= all (mc/final-member-hosts
                   all [(poll 1 {"n1" (entry "a" "Leader" 2 [#{"a" "x"}])})])))))))

(deftest check-membership-test
  (let [h [(poll 1 steady)
           (nemesis-op 40 :membership [add-d promote-d])
           (poll 45 {"n1" (entry "a" "Leader" 2 [abcd])
                     "n2" (entry "b" "Follower" 2 [abcd])
                     "n3" (entry "c" "Follower" 2 [abcd])
                     "n4" (entry "d" "Follower" 2 [abcd])})]
        r (mc/check-membership h)]
    (testing "a valid run with nothing for the init and probe checks is unknown overall"
      (is (= :unknown (:valid? r)))
      (is (true? (:valid? (:leaders r))))
      (is (true? (:valid? (:metrics r))))
      (is (true? (:valid? (:final r)))))
    (testing "a violation makes the whole result false"
      (is (false? (:valid? (mc/check-membership
                            (conj h (poll 50 {"n2" (entry "b" "Leader" 2 [abcd])})))))))))
