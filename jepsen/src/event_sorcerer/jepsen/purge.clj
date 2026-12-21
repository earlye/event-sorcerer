(ns event-sorcerer.jepsen.purge
  "The chain-purge scenario: a nemesis that builds a causal chain, asks the cluster to purge it with
  `events.evict_immediately`, and puts a fault in the way, over and over. The checks are in
  event-sorcerer.jepsen.purge-checker. See docs/adr/0008-chain-purge.md.

  One cycle, `run-cycle!`:

  1. Write a chain to config/chain-topic. The root is a plain event. Each member links to an
     earlier member that has been acknowledged, under config/chain-link, so the server has stored
     the target by the time that it applies the member, and records the link. A member whose write
     was not acknowledged is never used as a link target.
  2. Write three decoys that a purge must not delete: an event with no links, an event that links
     to the chain's root under another key (config/decoy-link), and an event that links to the
     first decoy under the chain's own key.
  3. Publish `events.evict_immediately` for the root, following config/chain-link. A client may
     publish it because the `api` binary's default allow-list is `*`, and this test passes no
     `--allowed-event-kinds`.
  4. Inject the fault, hold it, heal it, and wait for `events.evict_completed` in es.evict.

  The faults, one per cycle, in this order (`cycle-faults` picks which ones from --faults):

  :none            No fault. A control.
  :kill-leader     SIGKILL the leader right after the request, restart it after the hold. A new
                   leader has to resume the purge from the replicated table.
  :pause-leader    SIGSTOP the leader for the hold.
  :partition-leader  Cut the leader off from the other nodes for the hold.
  :lag-follower    SIGSTOP a follower before the chain is written, and resume it only after
                   the purge has completed on the others. The follower cannot replay the log that
                   held the purged data: it catches up from a checkpoint.
  :restart-all     No fault until the purge has completed. Then SIGKILL every node and start them
                   again, so that the data must stay gone across a restart. If the purge request
                   is not acknowledged, the cycle does not restart the nodes.

  Each completed cycle is one nemesis operation whose :value records what was written, what the
  server acknowledged and what the cycle observed. A cycle never throws once the chain is being
  written: a failure is recorded as :error, so that an acknowledged purge is not lost from the
  history."
  (:require [cheshire.core :as json]
            [clojure.tools.logging :refer [info warn]]
            [event-sorcerer.jepsen.catch-up :as catch-up]
            [event-sorcerer.jepsen.client :as client]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.net :as net]))

(def chain-kind "The event kind of chain members, the root and the decoys." "jepsen.chained")

(def evict-kind "The kind of a purge request." "events.evict_immediately")

(def default-chain-length "Members written under the root, when --chain-length is not given." 12)

(def hold-ms "How long a fault stays in place after the purge request." 6000)

(def completion-timeout-ms "How long a cycle waits for a purge to complete after it heals." 60000)

(def warmup-seconds "How long the writes run before the first cycle." 5)

(def gap-seconds "How long the writes run between one cycle and the next." 2)

(defn cycle-faults
  "The faults of the cycles, in order, for the --faults set `faults`. :none always runs first.
  :kill adds :kill-leader and :restart-all, :pause adds :pause-leader and :lag-follower, and
  :partition adds :partition-leader. The other faults of --faults do not apply here."
  [faults]
  (let [faults (set faults)]
    (vec (concat [:none]
                 (when (:kill faults) [:kill-leader])
                 (when (:pause faults) [:pause-leader])
                 (when (:partition faults) [:partition-leader])
                 (when (:pause faults) [:lag-follower])
                 (when (:kill faults) [:restart-all])))))

(defn- new-id [] (str (java.util.UUID/randomUUID)))

(defn- publish!
  "Publishes `value` with the client's write path, which retries and follows redirects. Returns the
  completed operation."
  [test node value]
  (client/write! test {:f :write :value value} node))

(defn- acked? [op] (= :ok (:type op)))

(defn- pick-target
  "The member that the next one links to: the newest acknowledged one half of the time, which
  makes the chain deep, and any acknowledged one otherwise, which makes it wide."
  [acked]
  (if (< (rand) 0.5) (peek acked) (rand-nth acked)))

(defn build-chain!
  "Writes a chain of `chain-length` members under a new root, and the three decoys, through `node`.
  Returns
    {:root           the root's id
     :root-acked?    false when the root was not acknowledged, in which case nothing else was
                     written
     :attempted      every id that was written, acknowledged or not
     :members-acked  the root and every member whose write was acknowledged. Each of them links,
                     through acknowledged events only, to the root
     :decoys-acked   the decoys whose writes were acknowledged}.
  With an `attempted*` atom of a vector, adds each id to it before writing that id, so that a
  caller whose build throws part-way still knows what may be on the cluster."
  ([test node chain-length] (build-chain! test node chain-length nil))
  ([test node chain-length attempted*]
   (let [attempted (or attempted* (atom []))
         root-id   (new-id)
         write!    (fn [id links]
                     (swap! attempted conj id)
                     (acked? (publish! test node (cond-> {:topic config/chain-topic
                                                          :id    id
                                                          :kind  chain-kind}
                                                   links (assoc :links links)))))]
     (if-not (write! root-id nil)
       {:root root-id :root-acked? false :attempted @attempted :members-acked [] :decoys-acked []}
       (let [members   (reduce (fn [acked _]
                                 (let [id (new-id)]
                                   (cond-> acked
                                     (write! id {config/chain-link (pick-target acked)}) (conj id))))
                               [root-id]
                               (range chain-length))
             plain-id  (new-id)
             plain?    (write! plain-id nil)
             audit-id  (new-id)
             audit?    (write! audit-id {config/decoy-link root-id})
             under-id  (new-id)
             under?    (and plain? (write! under-id {config/chain-link plain-id}))]
         {:root          root-id
          :root-acked?   true
          :attempted     @attempted
          :members-acked members
          :decoys-acked  (cond-> []
                           plain? (conj plain-id)
                           audit? (conj audit-id)
                           under? (conj under-id))})))))

(defn request-purge!
  "Publishes `events.evict_immediately` for the chain at `root-id`, through `node`. Returns
  {:id the request's es-id, :outcome :acked, :indeterminate or :failed, :error}."
  [test node root-id]
  (let [id (new-id)
        op (publish! test node {:topic        config/evict-topic
                                :id           id
                                :kind         evict-kind
                                :content-type "application/json"
                                :body         (json/generate-string
                                               {:start_of_chain         root-id
                                                :events_caused_via_link config/chain-link})})]
    {:id      id
     :outcome (case (:type op) :ok :acked :info :indeterminate :failed)
     :error   (:error op)}))

(defn await-completion!
  "Polls `nodes` until one of them lists an events.evict_completed event for `request-id` in
  es.evict. Returns {:node :deleted} for the first that does, or nil after `timeout-ms`."
  [request-id nodes timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (or (some (fn [node]
                  (when-let [deleted (get (client/read-completions node) request-id)]
                    {:node node :deleted deleted}))
                (shuffle nodes))
          (when (< (System/currentTimeMillis) deadline)
            (config/sleep! 500)
            (recur))))))

(defn- leader! [test]
  (or (es-db/leader-node (:nodes test))
      (throw (ex-info "no node reports itself leader, so there is none to fault" {}))))

(defn- pause! [test node]
  (es-db/on-node! test node #(db/pause! (:db test) test node))
  (catch-up/await-responding! node false))

(defn heal!
  "Undoes what `inject!` returned."
  [test {:keys [fault node]}]
  (case fault
    :kill-leader                   (es-db/on-node! test node #(es-db/start-node! test node))
    (:pause-leader :lag-follower)  (do (es-db/on-node! test node #(db/resume! (:db test) test node))
                                       (catch-up/await-responding! node true))
    :partition-leader              (net/heal! (:net test) test)))

(defn inject!
  "Puts `fault` in place and returns what `heal!` needs, or nil for a fault that has nothing to
  heal. When putting the fault in place throws part-way, heals what was done and rethrows."
  [test fault]
  (let [in-place (fn [node f]
                   (try (f)
                        (catch Exception e
                          (try (heal! test {:fault fault :node node})
                               (catch Exception h
                                 (warn h "could not heal the part of" fault "that was in place")))
                          (throw e))))]
    (case fault
      (:none :restart-all) nil
      :kill-leader      (let [leader (leader! test)]
                          (in-place leader #(es-db/on-node! test leader es-db/kill-node!))
                          {:fault fault :node leader})
      :pause-leader     (let [leader (leader! test)]
                          (in-place leader #(pause! test leader))
                          {:fault fault :node leader})
      :partition-leader (let [leader (leader! test)]
                          (in-place leader #(catch-up/isolate! test leader))
                          {:fault fault :node leader})
      :lag-follower     (let [node (catch-up/random-follower test)]
                          (in-place node #(pause! test node))
                          {:fault fault :node node}))))

(defn restart-all!
  "Kills every node, starts every node again, and waits for a leader."
  [test]
  (c/on-nodes test (fn [_ _] (es-db/kill-node!)))
  (c/on-nodes test (fn [t node] (es-db/start-node! t node)))
  (es-db/await-leader! (first (:nodes test)) 60000))

(defn run-cycle!
  "One cycle (see the namespace docstring) with `fault`. `opts` may hold :chain-length. Returns a
  map with
    :fault          the fault
    :fault-node     the node that the fault hit, if any
    :chain          what `build-chain!` returned
    :request        what `request-purge!` returned, when the root was acknowledged
    :completion     {:node :deleted} when a completion showed up after the heal, nil when none did
    :completed-while-lagging?  for :lag-follower: the others completed it while the follower
                    was away
    :restarted-all? for :restart-all
    :error          the exception message, when the cycle failed part-way."
  [test fault {:keys [chain-length] :or {chain-length default-chain-length}}]
  (let [acc      (atom {:fault fault})
        add!     (fn [m] (swap! acc merge m))
        attempted* (atom [])
        state    (atom nil)
        inject-now! (fn []
                      (reset! state (inject! test fault))
                      (add! {:fault-node (:node @state)}))
        heal-now!   (fn []
                      (when-let [s @state]
                        (heal! test s)
                        (reset! state nil)))
        other-node  (fn [] (rand-nth (vec (remove #{(:node @state)} (:nodes test)))))]
    (try
      (when (= :lag-follower fault) (inject-now!))
      (let [chain (build-chain! test (other-node) chain-length attempted*)]
        (add! {:chain chain})
        (when (:root-acked? chain)
          (let [request (request-purge! test (other-node) (:root chain))]
            (add! {:request request})
            (when (= :acked (:outcome request))
              (if (= :lag-follower fault)
                (add! {:completed-while-lagging?
                       (boolean (await-completion! (:id request)
                                                   (remove #{(:node @state)} (:nodes test))
                                                   completion-timeout-ms))})
                (do (inject-now!)
                    (when @state (config/sleep! hold-ms))))
              (heal-now!)
              (add! {:completion (await-completion! (:id request) (:nodes test)
                                                    completion-timeout-ms)})
              (when (= :restart-all fault)
                (restart-all! test)
                (add! {:restarted-all? true}))))))
      (catch InterruptedException e (throw e))
      (catch Exception e
        (warn e "chain-purge cycle with" fault "failed")
        (add! {:error (str e)})
        ;; The chain may have been written in part. Its ids are on the cluster, and the checker
        ;; must not report them as ids that no cycle wrote.
        (when (and (not (:chain @acc)) (seq @attempted*))
          (add! {:chain {:root          (first @attempted*)
                         :root-acked?   false
                         :attempted     @attempted*
                         :members-acked []
                         :decoys-acked  []}})))
      (finally
        (try (heal-now!)
             (catch Exception e
               (warn e "could not heal after the" fault "cycle")
               (add! {:heal-error (str e)})))))
    (info "chain-purge cycle" fault "done:" (select-keys @acc [:request :completion :error]))
    @acc))

(defn- nemesis-op [f value] {:type :info :f f :value value})

(defn cycle-ops
  "One round of the generator: for each fault of `cycle-faults`, a :purge-cycle operation and a
  pause for writes."
  [faults]
  (into []
        (mapcat (fn [fault] [(nemesis-op :purge-cycle fault) (gen/sleep gap-seconds)]))
        (cycle-faults faults)))

(defn generator
  "The nemesis operations of the scenario: a pause for writes, then every cycle of `cycle-faults`
  for the test's --faults, over and over until the time limit."
  [{:keys [faults]}]
  [(gen/sleep warmup-seconds)
   (gen/cycle (cycle-ops faults))])

(defn final-generator
  "Undoes every fault that a cycle cut short."
  []
  [{:type :info :f :heal-all}])

(defn nemesis
  "The nemesis for the scenario. :purge-cycle runs one cycle with the fault in its value, and
  :heal-all resumes and restarts every node and heals the network. `opts` has :chain-length."
  [opts]
  (reify nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (case (:f op)
        :purge-cycle (assoc op :value (run-cycle! test (:value op) opts))
        :heal-all    (do (catch-up/heal-all! test) (assoc op :value :healed))))
    (teardown! [_ _test])))
