(ns event-sorcerer.jepsen.membership-nemesis
  "A nemesis that changes the cluster membership while the other faults run, as a package that
  composes with the ones in jepsen.nemesis.combined.

  :membership runs one scenario, named by the op's value:

  :rotate-follower      add a spare as a learner, promote it, remove a follower, wipe that node
  :rotate-leader        the same, but remove the leader, which removes itself
  :rotate-follower-dup  the same as :rotate-follower, with every request sent twice at once and
                        once more afterwards
  :wipe-rejoin          wipe a follower, remove its old id, restart it, and add and promote its
                        new id (the operator procedure of ADR 0007)
  :init-again           call /init on a node that already holds the group

  The generator runs :init-again once, first, and then picks among the other scenarios at random.

  :learner-probe waits for a leader and adds up to two spares as learners. It then partitions the
  leader and the learners from the other nodes, and tries to publish through each of them. The
  leader's side holds one of the three voters, so it cannot commit. If the learners counted toward
  the quorum, that side would hold three of five members and could commit; counted correctly, it
  holds one of three. The other side holds two voters, and the probe does not write through it. So
  no write may be acknowledged. The probe heals the partition, promotes one learner and removes it
  and wipes it. It leaves the other learner in the membership. The probe controls the partition
  itself, so it runs in a phase of its own, after the random faults have healed.

  Each op completes with :steps, the requests that it sent and what became of them."
  (:require [clojure.tools.logging :refer [warn]]
            [event-sorcerer.jepsen.client :as es-client]
            [event-sorcerer.jepsen.membership :as m]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as n]
            [jepsen.net :as net]))

(def scenarios
  [:rotate-follower :rotate-leader :rotate-follower-dup :wipe-rejoin :init-again])

(def random-scenarios
  "The scenarios that the generator picks at random. :init-again runs once, first, instead."
  (vec (remove #{:init-again} scenarios)))

(def probe-writes-per-side 2)

(def probe-wait-ms "How long the probe waits for a leader." 60000)

(defn- probe-write
  "Publishes `id` through `host` once, with no redirect and no retry. Returns a map with the :id,
  the :host and a :result:

  :acked      the node acknowledged the write as applied or duplicate
  :refused    the node refused the write: a 200 whose outcome is rejected, or a 500, 503 or 504.
              :status says which.
  :no-answer  the request timed out or the connection failed
  :error      any other status, such as a 404 or a 400, a 200 with a body that has no outcome, or
              any other exception. These are bugs in the harness and show nothing about the
              server."
  [host id]
  (try (let [{:keys [status body]} (es-client/publish host "jepsen-a" id)
             outcome               (when (= 200 status) (es-client/parse-outcome body))]
         {:id id :host host :status status :outcome outcome
          :result (cond (contains? #{"applied" "duplicate"} outcome) :acked
                        (or (= "rejected" outcome) (contains? #{500 503 504} status)) :refused
                        :else :error)})
       (catch InterruptedException e (throw e))
       (catch java.io.IOException e {:id id :host host :result :no-answer :error (str e)})
       (catch Exception e {:id id :host host :result :error :error (str e)})))

(defn- await-polls
  "Polls every node until some node names a leader, for up to `timeout-ms`. Returns the last
  polls."
  [test timeout-ms]
  (let [deadline (+ (m/now-ms) timeout-ms)]
    (loop []
      (let [polls (m/poll-nodes (:nodes test))]
        (if (or (:leader (m/view polls)) (> (m/now-ms) deadline))
          polls
          (do (Thread/sleep 1000) (recur)))))))

(defn learner-probe!
  "Runs the probe described at the top of this file. Before the partition it sends one control
  write through the leader. It then records one :learner-probe step with the control write, every
  write that it tried, the ids of the ones that were acknowledged, and the learners. When no
  learner could be added it records a :skip step and no :learner-probe step."
  [test acc]
  (let [polls  (await-polls test probe-wait-ms)
        v      (m/view polls)
        hosts  (m/voter-hosts v)
        spares (->> (remove hosts (keys polls))
                    shuffle
                    (filter #(get-in polls [% :id]))
                    (take 2))]
    (cond
      (nil? (:leader v)) (m/skip! acc :learner-probe "no leader")
      (empty? spares)    (m/skip! acc :learner-probe
                                  "no node outside the voter set answers with a member id")
      :else
      (let [leader (:leader v)
            cands  (into [leader] (remove #{leader} hosts))
            added  (->> spares
                        (map (fn [spare]
                               (let [spare-id (get-in polls [spare :id])
                                     step     (m/run-step! acc :add-learner cands
                                                           (m/admin-route "add-learner")
                                                           {:id spare-id
                                                            :base_url (m/raft-url spare)}
                                                           {:ids #{spare-id} :host spare
                                                            :voters-before (:voters v)
                                                            :voters-intended (:voters v)})]
                                 [spare spare-id step])))
                        doall
                        (filterv (fn [[_ _ step]] (= :ok (:outcome step)))))]
        (if (empty? added)
          (m/skip! acc :learner-probe "no learner could be added")
          (let [learners (mapv first added)
                with     (into [leader] learners)
                others   (remove (set with) (:nodes test))
                grudge   (n/complete-grudge [with others])
                tries    (for [host with
                               _ (range probe-writes-per-side)]
                           [host (str (java.util.UUID/randomUUID))])
                control  (probe-write leader (str (java.util.UUID/randomUUID)))
                start    (m/now-ns)
                results  (volatile! [])
                ;; The step is recorded in the finally, so a fault while the partition is set up
                ;; still leaves the control write's id and the planned ids in the record.
                record!  (fn []
                           (swap! acc conj
                                  {:action :learner-probe :outcome :ok
                                   :leader leader :learners learners
                                   :control (select-keys control [:id :host :result :status :error])
                                   :probe-ids (into #{(:id control)} (map second) tries)
                                   :acked (into #{} (comp (filter #(= :acked (:result %)))
                                                          (map :id))
                                                @results)
                                   :writes (mapv #(select-keys % [:id :host :result :status :error])
                                                 @results)
                                   :start-ns start :end-ns (m/now-ns)}))
                [spare spare-id] (first added)]
            (try
              (try
                (net/drop-all! test grudge)
                (Thread/sleep 1000)
                (vreset! results
                         (vec (doall (pmap (fn [[host id]] (probe-write host id)) tries))))
                (finally
                  (net/heal! (:net test) test)))
              (finally
                (record!)))
            (m/promote-then-remove! test acc {:spare spare :spare-id spare-id
                                              :victim :spare})))))))

(defn nemesis
  "Handles :membership and :learner-probe."
  []
  (reify
    n/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (let [acc (atom [])]
        (try
          (case (:f op)
            :membership    (m/run-scenario! test acc (:value op))
            :learner-probe (learner-probe! test acc))
          (assoc op :steps @acc)
          (catch InterruptedException e (throw e))
          (catch Exception e
            (warn e "membership operation failed" (:f op) (:value op))
            (assoc op :steps @acc :error (str e))))))
    (teardown! [_ _test])

    n/Reflection
    (fs [_] #{:membership :learner-probe})))

(defn package
  "A nemesis package like those in jepsen.nemesis.combined. `opts` has :interval. The generator
  starts one scenario about every two intervals, because a scenario takes seconds to complete. It
  runs :init-again first, and then a random one of the others each time. The probe has no place
  in it, because it needs the network to itself."
  [{:keys [interval]}]
  {:nemesis         (nemesis)
   :generator       (gen/stagger (* 2 interval)
                                 [(gen/once {:type :info :f :membership :value :init-again})
                                  (gen/mix (for [s random-scenarios]
                                             (gen/repeat {:type :info :f :membership :value s})))])
   :final-generator nil
   :perf            #{{:name  "membership change"
                       :fs    #{:membership}
                       :color "#A0C4E8"}}})

(def probe-generator
  "One learner probe, for a phase in which no other fault is active."
  (gen/once {:type :info :f :learner-probe}))
