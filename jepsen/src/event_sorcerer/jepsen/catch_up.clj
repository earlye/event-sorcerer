(ns event-sorcerer.jepsen.catch-up
  "The checkpoint catch-up scenarios: a nemesis and the generators that drive it.

  checkpoint-lag: keep one follower away (SIGSTOP, or a partition) while the writes continue far
  enough past `every + keep` entries that the leader compacts its log beyond the follower, then
  bring the follower back. It can only catch up from a checkpoint. Right after that, the nemesis
  watches for the transfer to start and interrupts it, by killing the leader or by partitioning the
  follower from it, and then heals.

  checkpoint-wipe: wipe one follower's data and rejoin it as a new member (db/wipe-and-rejoin!), so
  that it also has to install a checkpoint.

  Both set config/catch-up-target to the node that is catching up, which is where :peek reads go.
  The target is named only once the node is catching up: when the follower resumes, or when the
  wiped node's old process has been killed. Peeks before that go to the client's own node.
  The completed :resume-follower and :wipe-rejoin operations carry what the checker's checkpoint
  precondition needs."
  (:require [clojure.tools.logging :refer [info warn]]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.net :as net]))

(def transfer-timeout-ms
  "How long to watch for a checkpoint transfer to start before interrupting anyway."
  15000)

(def fallback-delay-ms
  "How long to wait after `transfer-timeout-ms` before interrupting, when no transfer was seen."
  1000)

(def signal-timeout-ms
  "How long to wait for a paused node to stop answering, or a resumed node to answer again."
  15000)

(def poll-interval-ms "How often to look for a staged checkpoint." 25)

(def warmup-seconds "How long the writes run before the first fault." 5)

(defn lag-seconds
  "How long to keep a follower away so that the leader writes past `every` + `keep-entries`
  entries, with room to spare: twice the time to write `every` + `keep-entries` entries at `rate`
  writes per second, and at least `warmup-seconds`. When :peek? is set, a fifth of the operations
  are reads, so the wait covers about 1.6 times that many entries."
  [rate every keep-entries]
  (max warmup-seconds (long (Math/ceil (/ (* 2 (+ every keep-entries)) rate)))))

(defn- nemesis-op [f] {:type :info :f f})

(defn lag-generator
  "The nemesis operations of checkpoint-lag, as a sequence. `opts` has :rate,
  :checkpoint-every-entries, :checkpoint-keep-entries and :interrupt (:kill-leader, :partition or
  :none)."
  [{:keys [rate checkpoint-every-entries checkpoint-keep-entries interrupt]}]
  (into [(gen/sleep warmup-seconds)
         (nemesis-op :lag-follower)
         (gen/sleep (lag-seconds rate checkpoint-every-entries checkpoint-keep-entries))
         (nemesis-op :resume-follower)]
        (when-not (= :none interrupt)
          [(nemesis-op :interrupt-transfer)
           (gen/sleep warmup-seconds)
           (nemesis-op :heal-interrupt)])))

(defn wipe-generator
  "The nemesis operations of checkpoint-wipe: let the leader compact its log, then wipe a node."
  [{:keys [rate checkpoint-every-entries checkpoint-keep-entries]}]
  [(gen/sleep (lag-seconds rate checkpoint-every-entries checkpoint-keep-entries))
   (nemesis-op :wipe-rejoin)])

(defn final-generator
  "Undoes every fault that the scenario may have left in place."
  []
  [(nemesis-op :heal-all)])

(def ^:private on-node! es-db/on-node!)
(def ^:private others es-db/others)

(defn- random-follower
  "A random node other than the leader."
  [test]
  (let [leader (es-db/leader-node (:nodes test))]
    (rand-nth (vec (remove #{leader} (:nodes test))))))

(defn- await-responding!
  "Polls `node`'s metrics until it answers (`responding?` true) or stops answering (false). Throws
  after `signal-timeout-ms`, because a SIGSTOP or SIGCONT that did nothing would leave the
  scenario testing something other than what it claims."
  [node responding?]
  (let [deadline (+ (System/currentTimeMillis) signal-timeout-ms)]
    (loop []
      (cond
        (= responding? (some? (es-db/metrics node))) true
        (> (System/currentTimeMillis) deadline)
        (throw (ex-info (str node " did not " (if responding? "resume answering" "stop answering"))
                        {:node node}))
        :else (do (Thread/sleep poll-interval-ms) (recur))))))

(defn- isolate!
  "Drops every packet between `node` and the other nodes."
  [test node]
  (net/drop-all! test (nemesis/complete-grudge [[node] (others test node)])))

(defn- purged-index
  "How far `node`'s log is compacted, or nil when it is not known."
  [node]
  (when node (es-db/log-index (:purged (es-db/metrics node)))))

(defn lag-follower!
  "Takes a random follower out of the cluster the way `how` says (:pause or :partition) and
  records the last index that it had applied. Does not name the catch-up target, because a
  partitioned node still answers peeks and is not catching up yet.
  Returns {:node :how :fell-behind-index}."
  [test how]
  (let [node    (random-follower test)
        applied (or (es-db/log-index (:last_applied (es-db/metrics node)))
                    (throw (ex-info "cannot read the follower's last applied index" {:node node})))]
    (info "making" node "fall behind by" (name how) "at index" applied)
    (case how
      :pause     (do (on-node! test node #(db/pause! (:db test) test node))
                     (await-responding! node false))
      :partition (isolate! test node))
    {:node node :how how :fell-behind-index applied}))

(defn resume-follower!
  "Brings back the follower that `lag-follower!` took away, names it as config/catch-up-target,
  and reads how far the leader's log is compacted.
  Returns {:node :how :fell-behind-index :leader :leader-purged}."
  [test {:keys [node how fell-behind-index]}]
  (case how
    :pause     (do (on-node! test node #(db/resume! (:db test) test node))
                   (await-responding! node true))
    :partition (net/heal! (:net test) test))
  (reset! config/catch-up-target node)
  (let [leader (es-db/leader-node (others test node))]
    (info "resumed" node "; its leader" leader "has purged through" (purged-index leader))
    {:node node :how how :fell-behind-index fell-behind-index
     :leader leader :leader-purged (purged-index leader)}))

(defn await-transfer
  "Polls `node` until it reports a staged checkpoint, which means that a transfer is in progress.
  Returns true, or false if none shows up within `timeout-ms`. The endpoint answers nil both when
  nothing is staged and when it cannot be reached, so a false result is logged with that caveat."
  [node timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (cond
        (es-db/staged-checkpoint node) true
        (> (System/currentTimeMillis) deadline)
        (do (warn "no staged checkpoint on" node "within" timeout-ms "ms; either no transfer"
                  "started or the eviction-cleanup endpoint did not answer")
            false)
        :else (do (Thread/sleep poll-interval-ms) (recur))))))

(defn interrupt-transfer!
  "Waits for `node` to start receiving a checkpoint, then kills the leader or partitions `node`
  from it, as `how` says (:kill-leader or :partition). When no transfer shows up within
  `transfer-timeout-ms`, the interruption comes `fallback-delay-ms` after that. Throws when no
  node reports itself leader, so that an interruption that did not happen is not recorded as one.
  Returns {:node :how :leader :transfer-seen?}."
  [test node how]
  (let [seen?  (await-transfer node transfer-timeout-ms)
        _      (when-not seen? (Thread/sleep fallback-delay-ms))
        leader (es-db/leader-node (others test node))]
    (when-not leader
      (throw (ex-info "cannot interrupt the transfer: no leader" {:node node :how how})))
    (info "interrupting the transfer to" node "by" (name how) "of" leader "; transfer seen:" seen?)
    (case how
      :kill-leader (on-node! test leader es-db/kill-node!)
      :partition   (net/drop-all! test (nemesis/complete-grudge [[node] [leader]])))
    {:node node :how how :leader leader :transfer-seen? seen?}))

(defn heal-interrupt!
  "Undoes `interrupt-transfer!`: restarts the killed leader and heals the partition."
  [test {:keys [how leader]}]
  (case how
    :kill-leader (on-node! test leader #(es-db/start-node! test leader))
    :partition   (net/heal! (:net test) test)))

(defn heal-all!
  "Resumes and restarts every node, and heals the network. Safe to call when nothing is wrong."
  [test]
  (net/heal! (:net test) test)
  (c/on-nodes test (fn [t node]
                     (db/resume! (:db t) t node)
                     (es-db/start-node! t node))))

(defn wipe-rejoin!
  "Wipes a random follower and rejoins it. The node becomes config/catch-up-target once its old
  process is killed, so a peek that succeeds comes from the restarted node.
  Returns {:node :old-id :new-id :fell-behind-index :leader-purged}, where :fell-behind-index
  is -1 because the node starts from nothing."
  [test]
  (let [node (random-follower test)
        ids  (es-db/wipe-and-rejoin! test node
                                     :after-kill #(reset! config/catch-up-target node))]
    (assoc ids
           :node node
           :fell-behind-index -1
           :leader-purged (purged-index (es-db/leader-node (others test node))))))

(defn catch-up-nemesis
  "The nemesis for both scenarios. `opts` has :lag-fault (:pause or :partition) and :interrupt
  (:kill-leader, :partition or :none)."
  [{:keys [lag-fault interrupt]}]
  (let [state (atom {})]
    (reify nemesis/Nemesis
      (setup! [this _test]
        (reset! config/catch-up-target nil)
        this)
      (invoke! [_ test op]
        (let [need (fn [k] (or (get @state k)
                               (throw (ex-info (str (name (:f op)) " needs an earlier " (name k))
                                               {:f (:f op)}))))
              done (fn [k value] (swap! state assoc k value) (assoc op :value value))]
          (case (:f op)
            :lag-follower       (done :lag (lag-follower! test lag-fault))
            :resume-follower    (done :resumed (resume-follower! test (need :lag)))
            :interrupt-transfer (done :interrupted
                                      (interrupt-transfer! test (:node (need :lag)) interrupt))
            :heal-interrupt     (do (heal-interrupt! test (need :interrupted))
                                    (assoc op :value :healed))
            :wipe-rejoin        (done :wiped (wipe-rejoin! test))
            :heal-all           (do (heal-all! test) (assoc op :value :healed)))))
      (teardown! [_ _test]))))
