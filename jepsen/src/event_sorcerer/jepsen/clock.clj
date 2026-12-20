(ns event-sorcerer.jepsen.clock
  "A clock skew fault for the api processes, packaged like the ones in jepsen.nemesis.combined.

  jepsen.nemesis.time sets the node's clock with clock_settime. The node containers share the
  host kernel's wall clock, so that would skew every node and the control container together. This
  fault skews one process instead: db/start-node! runs the api binary under libfaketime, which
  reads its setting from the file db/faketime-file at every call. The nemesis rewrites that file.
  Only the wall clock changes. The monotonic clock stays real, so election timeouts are unaffected
  and the fault is that nodes disagree about the time of day.

  A setting is a libfaketime string: \"+90\" is 90 seconds ahead of real time, \"-90\" is behind,
  and \"+0 x2\" runs the clock at twice the real speed."
  (:require [event-sorcerer.jepsen.db :as es-db]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as n]
            [jepsen.nemesis.combined :as nc]))

(defn clock-nemesis
  "Responds to :clock-forward, :clock-backward, :clock-drift and :clock-reset. The :value is a map
  from node to the libfaketime setting for that node."
  []
  (reify
    n/Reflection
    (fs [_] #{:clock-forward :clock-backward :clock-drift :clock-reset})

    n/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (let [settings (:value op)]
        (c/on-nodes test (keys settings)
                    (fn [_ node] (es-db/write-faketime! (get settings node))))
        op))
    (teardown! [_ _test])))

(def jump-seconds "How far a clock jumps, in seconds." [5 60 3600 86400])

(def drift-rates "How many times faster than real time a drifting clock runs." [0.5 2 10])

(def skews
  "Each fault as [f setting-fn]. The setting function runs once per node, so that nodes differ."
  [[:clock-forward  #(str "+" (rand-nth jump-seconds))]
   [:clock-backward #(str "-" (rand-nth jump-seconds))]
   [:clock-drift    #(str "+0 x" (rand-nth drift-rates))]])

(defn clock-package
  "A nemesis and generator package that jumps clocks forward and backward, makes them drift, and
  resets them. Options as for jepsen.nemesis.combined/nemesis-package: `:faults` must contain
  :clock, and `{:clock {:targets [...]}}` lists the node specs to choose from."
  [opts]
  (let [needed?  ((:faults opts) :clock)
        db       (:db opts)
        targets  (:targets (:clock opts) [:one :majority :all])
        start    (fn [test _ctx]
                   (let [nodes       (nc/db-nodes test db (rand-nth targets))
                         [f setting] (rand-nth skews)]
                     {:type  :info
                      :f     f
                      :value (zipmap nodes (repeatedly (count nodes) setting))}))
        reset-op (fn [test _ctx]
                   {:type  :info
                    :f     :clock-reset
                    :value (zipmap (:nodes test) (repeat es-db/faketime-neutral))})]
    {:generator       (when needed?
                        (gen/stagger (:interval opts nc/default-interval)
                                     (gen/flip-flop start (repeat reset-op))))
     :final-generator (when needed? (gen/once reset-op))
     :nemesis         (clock-nemesis)
     :perf            #{{:name  "clock"
                         :start #{:clock-forward :clock-backward :clock-drift}
                         :stop  #{:clock-reset}
                         :color "#A0E9E3"}}}))
