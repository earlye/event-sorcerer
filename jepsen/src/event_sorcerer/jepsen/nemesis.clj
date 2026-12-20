(ns event-sorcerer.jepsen.nemesis
  "Partitions that sit on the edge of quorum, as a package that composes with the ones in
  jepsen.nemesis.combined.

  The shapes, for a cluster of n nodes:

  :two-three               a random split into floor(n/2) nodes and the rest.
  :ring                    a majority ring: every node sees a different majority.
  :isolate-leader          the current leader alone against everyone else.
  :isolate-leader-follower the current leader and one random follower against the rest.
  :bridge                  two halves that cannot talk to each other, joined by one node that
                           reaches both.

  A shape that needs the leader picks a random node when no node reports itself leader."
  (:require [clojure.set :as set]
            [clojure.tools.logging :refer [info]]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as n]
            [jepsen.net :as net]))

(def shapes #{:two-three :ring :isolate-leader :isolate-leader-follower :bridge})

(defn- leader-and-followers [db test]
  (let [leader (or (first (shuffle (db/primaries db test)))
                   (do (info "no node reports itself leader; using a random node")
                       (rand-nth (:nodes test))))]
    [leader (shuffle (remove #{leader} (:nodes test)))]))

(defn grudge
  "Who each node must drop traffic from, for `shape`."
  [db test shape]
  (let [nodes (:nodes test)]
    (case shape
      :two-three (let [s (shuffle nodes)
                       k (quot (count s) 2)]
                   (n/complete-grudge [(take k s) (drop k s)]))
      :ring (n/majorities-ring nodes)
      :isolate-leader (let [[leader others] (leader-and-followers db test)]
                        (n/complete-grudge [[leader] others]))
      :isolate-leader-follower (let [[leader others] (leader-and-followers db test)]
                                 (n/complete-grudge [[leader (first others)] (rest others)]))
      :bridge (n/bridge (shuffle nodes)))))

(defn nemesis
  "Handles :start-shape, whose value is a shape, and :stop-shape, which heals the network."
  [db]
  (reify
    n/Nemesis
    (setup! [this test] (net/heal! (:net test) test) this)
    (invoke! [_ test op]
      (case (:f op)
        :start-shape (let [g (grudge db test (:value op))]
                       (net/drop-all! test g)
                       (assoc op :value [(:value op) g]))
        :stop-shape  (do (net/heal! (:net test) test)
                         (assoc op :value :network-healed))))
    (teardown! [_ test] (net/heal! (:net test) test))

    n/Reflection
    (fs [_] #{:start-shape :stop-shape})))

(defn package
  "A nemesis package like those in jepsen.nemesis.combined. `opts` has :db, :interval and
  :faults, a collection of fault keywords. The ones that are in `shapes` are used and the others
  are ignored. With no shapes the generator is nil."
  [{:keys [db interval faults]}]
  (let [shapes (vec (sort (set/intersection (set faults) shapes)))]
    {:nemesis         (nemesis db)
     :generator       (when (seq shapes)
                        (gen/stagger interval
                                     (gen/flip-flop
                                      (gen/mix (for [s shapes]
                                                 (gen/repeat {:type :info :f :start-shape :value s})))
                                      (gen/repeat {:type :info :f :stop-shape}))))
     :final-generator (when (seq shapes) [{:type :info :f :stop-shape}])
     :perf            #{{:name  "partition shape"
                         :start #{:start-shape}
                         :stop  #{:stop-shape}
                         :color "#D6B3F0"}}}))
