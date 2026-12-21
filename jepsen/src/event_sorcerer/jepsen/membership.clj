(ns event-sorcerer.jepsen.membership
  "Membership changes through the admin routes, and what the test learns from the metrics route.

  `call!` sends one change and reports it as :ok, :fail or :info:

  - 200 is :ok.
  - 400, 409 and 502 are :fail. The server refused the request and changed nothing, unless an
    earlier attempt got a 500. A refusal after a 500 is :info with :error :refused-after-retry,
    because the earlier attempt may have been applied.
  - 307 is followed to the leader. 503 and 500 are retried, because a 503 means that the node is
    not the leader and a 500 means that an earlier change is still being committed. After a leader
    removes itself, the retry asks a remaining member for `current_leader`.
  - A connection that was refused, or that timed out before it was made, means that nothing was
    sent. The next candidate is tried. If the deadline passes with every attempt like that, the
    result is :fail with :error :unreachable.
  - A timeout after the request was sent, a 504, an exception and any other status leave it
    unknown whether the change happened, so the result is :info.

  Each request becomes a step, a map that the checker in event-sorcerer.jepsen.membership-checker
  reads. Every step has :action, :start-ns, :end-ns and :outcome. The :outcome is :ok, :fail or
  :info, or :skipped for a :skip step. The other keys depend on the :action:

  :add-learner, :promote, :remove-voters, :init
         :host   the node that the request is about
         :ids, :voters-before, :voters-intended
                 sets of member ids. Only the three membership actions have them.
         :status, :attempts, :node
                 the last HTTP status, the number of attempts and the node that answered last
         :voters-after   the voter set that a 200 reported (promote and remove-voters)
         :initialized    what a 200 from :init reported
         :error  a keyword when the outcome is :info or :fail without an answer: :deadline,
                 :unreachable, :exception, :unexpected-status or :refused-after-retry
         :detail the exception text for :exception, or the truncated response body for a :fail
                 that the server answered
         :concurrent, :retried   set on the duplicate requests of a :dup? scenario
  :recycle          :node, :new-id. A removed node was wiped and restarted as a spare.
  :await-convergence :node, :new-id, :converged?
  :rejoin           :node, :old-id, :new-id. The outcome is that of the promote.
  :abandon-rejoin   :node, :old-id. The removal of the old id did not succeed.
  :skip             :scenario, :reason
  :learner-probe    see event-sorcerer.jepsen.membership-nemesis

  The scenarios at the end of this file run several steps. They follow the operator
  procedure of docs/adr/0007-group-creation-requires-peer-agreement.md, which dev-cluster/tmprocs.yml
  also describes."
  (:require [cheshire.core :as json]
            [clojure.set :as set]
            [clojure.tools.logging :refer [info warn]]
            [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.db :as es-db]
            [event-sorcerer.jepsen.http :as http]
            [jepsen.control :as c]
            [jepsen.util :as util])
  (:import (java.net ConnectException URI)
           (java.net.http HttpConnectTimeoutException)))

(def attempt-timeout-ms
  "How long one HTTP attempt may take. The server waits up to 10 seconds for a learner."
  15000)
(def request-deadline-ms "How long one request keeps trying before it gives up." 45000)
(def retry-pause-ms 500)

(defn now-ms [] (System/currentTimeMillis))

(defn now-ns
  "Nanoseconds on the clock that history operations use for :time."
  []
  (util/relative-time-nanos))

;; ---------------------------------------------------------------------------------------------
;; Reading the metrics route

(defn host-of [url] (.getHost (URI. url)))

(defn parse-metrics
  "Reduces a parsed /cluster/{group}/metrics body to what the checks read:

  :id      the node's own member id
  :term    its current term, and :state its state, such as \"Leader\"
  :leader  the id that it believes leads, or nil
  :configs the membership configs as a vector of sets of ids. One set is a plain membership and
           two are a joint one.
  :voters  the union of the configs
  :nodes   a map of member id to host name, for every voter and learner
  :learners the ids in :nodes that are in no config

  Returns nil for nil."
  [m]
  (when m
    (let [mem     (get-in m [:membership_config :membership])
          ;; A node that holds no group state reports a config with no members; drop it.
          configs (into [] (comp (map #(into #{} (map str) %)) (remove empty?)) (:configs mem))
          nodes   (into {} (map (fn [[id n]] [(name id) (host-of (:base_url n))])) (:nodes mem))
          voters  (apply set/union #{} configs)]
      {:id       (:id m)
       :term     (:current_term m)
       :state    (:state m)
       :leader   (:current_leader m)
       :configs  configs
       :voters   voters
       :nodes    nodes
       :learners (set/difference (set (keys nodes)) voters)})))

(defn poll-nodes
  "A map of host to parsed metrics, for each of `nodes` that answers."
  [nodes]
  (->> nodes
       (pmap (fn [n] [n (parse-metrics (es-db/metrics n))]))
       (filter second)
       (into {})))

(defn leader-host
  "The host that `polls` say leads: the node in state Leader with the highest term, or else the
  host that some node names as `current_leader`. Nil when neither exists."
  [polls]
  (if-let [leaders (seq (filter (fn [[_ p]] (= "Leader" (:state p))) polls))]
    (key (apply max-key (comp #(or % 0) :term val) leaders))
    (some (fn [[_ p]] (when-let [l (:leader p)] (get (:nodes p) l))) polls)))

(defn view
  "What `polls` show of the cluster: {:leader host-or-nil, :voters ids, :nodes id->host}. The voters
  and nodes come from the leader's own report, or else from the report with the highest term. The
  voters are the newest config, which is the target of a change in progress."
  [polls]
  (let [leader (leader-host polls)
        ref    (or (get polls leader)
                   (when (seq polls)
                     (val (apply max-key (comp #(or % 0) :term val) polls))))]
    {:leader leader
     :voters (set (last (:configs ref)))
     :nodes  (:nodes ref {})}))

(defn voter-hosts
  "The hosts of the voters in a `view`."
  [{:keys [voters nodes]}]
  (set (keep nodes voters)))

(defn host->id [nodes host]
  (some (fn [[id h]] (when (= h host) id)) nodes))

;; ---------------------------------------------------------------------------------------------
;; Sending a change

(defn admin-route [action]
  (str "/cluster/" config/group "/" action))

(defn raft-url
  "The RAFT base URL of `host` that add-learner records for a learner."
  [host]
  (str (http/base-url host config/port) "/raft/" config/group))

(defn classify
  "What an HTTP status means for a membership request."
  [status]
  (cond
    (= 200 status)       :done
    (#{307 308} status)  :follow
    (#{500 503} status)  :retry
    (#{400 409 502} status) :refused
    :else                :unknown))

(defn- parse-body [body]
  (try (json/parse-string body true) (catch Exception _ body)))

(defn- trunc [s]
  (let [s (str s)] (if (> (count s) 300) (subs s 0 300) s)))

(defn call!
  "POSTs `body` as JSON to `route`, starting at the first of `candidates` and moving among them as
  the notes at the top of this file say. `ask` is the list of hosts to ask for the leader when a
  request must move; it defaults to `candidates`. Returns {:outcome :status :body :attempts :node},
  where :outcome is :ok, :fail or :info."
  ([candidates route body] (call! candidates route body candidates))
  ([candidates route body ask]
   (let [deadline (+ (now-ms) request-deadline-ms)
         url-for  (fn [host] (str (http/base-url host config/port) route))
         rotation (atom (cycle candidates))
         next-host! (fn [] (let [h (first @rotation)] (swap! rotation rest) h))]
     (loop [url      (url-for (next-host!))
            attempts 1
            applied? false]
       (let [r      (try (http/post-json url body attempt-timeout-ms)
                         (catch ConnectException e {:not-sent (str e)})
                         (catch HttpConnectTimeoutException e {:not-sent (str e)})
                         (catch InterruptedException e (throw e))
                         (catch Exception e {:unknown (str e)}))
             status (:status r)
             node   (host-of url)
             kind   (cond (:not-sent r) :retry
                          (:unknown r) :unknown
                          :else (classify status))
             give-up (fn []
                       (if (or applied? (not (:not-sent r)))
                         {:outcome :info :error :deadline :status status :node node :attempts attempts}
                         {:outcome :fail :error :unreachable :node node :attempts attempts}))]
         (case kind
           :done    {:outcome :ok :status 200 :body (parse-body (:body r)) :node node
                     :attempts attempts}
           ;; After a 500, an earlier attempt may have been applied, so a later refusal such as
           ;; "already a voter" does not show that nothing changed.
           :refused (if applied?
                      {:outcome :info :error :refused-after-retry :status status
                       :detail (trunc (:body r)) :node node :attempts attempts}
                      {:outcome :fail :status status :body (trunc (:body r)) :node node
                       :attempts attempts})
           :unknown {:outcome :info :status status
                     :error (if (:unknown r) :exception :unexpected-status)
                     :detail (:unknown r) :node node :attempts attempts}
           :follow  (if (and (:location r) (< (now-ms) deadline))
                      (recur (:location r) (inc attempts) applied?)
                      (give-up))
           :retry   (if (> (now-ms) deadline)
                      (give-up)
                      (do (Thread/sleep retry-pause-ms)
                          (recur (url-for (or (leader-host (poll-nodes ask)) (next-host!)))
                                 (inc attempts)
                                 (or applied? (= 500 status)))))))))))

(defn run-step!
  "Sends one request with `call!`, adds the step to `acc` (an atom of a vector) and returns it. The
  step has the :action, the start and end times, the outcome and whatever is in `extra`. An :ask
  key of `extra` is passed on to `call!` and not kept."
  [acc action candidates route body extra]
  (let [ask   (:ask extra candidates)
        extra (dissoc extra :ask)
        start (now-ns)
        r     (try (call! candidates route body ask)
                   (catch InterruptedException e (throw e))
                   (catch Exception e {:outcome :info :error :exception :detail (str e)}))
        b     (:body r)
        s     (merge {:action action :start-ns start :end-ns (now-ns)}
                     extra
                     (select-keys r [:outcome :status :attempts :error :detail :node])
                     (when (and (= :ok (:outcome r)) (sequential? b))
                       {:voters-after (into #{} (map str) b)})
                     (when (and (= :ok (:outcome r)) (map? b) (contains? b :initialized))
                       {:initialized (:initialized b)})
                     (when (and (= :fail (:outcome r)) (:body r))
                       {:detail (:body r)}))]
    (swap! acc conj s)
    s))

(defn request!
  "`run-step!`, or with `dup?` the same request twice at once and then once more, to exercise
  concurrent and repeated requests. Returns the step that is most informative: an :ok one if any."
  [acc dup? action candidates route body extra]
  (if dup?
    (let [rs    (->> (repeatedly 2 #(future (run-step! acc action candidates route body
                                                       (assoc extra :concurrent true))))
                     doall
                     (mapv deref))
          again (run-step! acc action candidates route body (assoc extra :retried true))]
      (or (first (filter #(= :ok (:outcome %)) (conj rs again))) again))
    (run-step! acc action candidates route body extra)))

(defn skip!
  "Records that a scenario could not start, and why."
  [acc scenario reason]
  (info "membership scenario" scenario "skipped:" reason)
  (swap! acc conj {:action :skip :scenario scenario :reason reason
                   :start-ns (now-ns) :end-ns (now-ns) :outcome :skipped}))

;; ---------------------------------------------------------------------------------------------
;; Node processes

(defn refresh-peers!
  "Sets every node's peer list in the flags atom to the voters other than itself, so that the next
  restart of any node, including one that a kill fault restarts, lists the current voters."
  [test hosts]
  (doseq [n (:nodes test)]
    (es-db/update-flags! test n assoc :peers (vec (remove #{n} (sort hosts))))))

(defn stop-and-wipe!
  "Keeps `host` down and deletes its storage. The hold stops a fault's restart from bringing it
  back before the operator procedure says so."
  [test host]
  (es-db/update-flags! test host assoc :hold? true :bootstrap? false)
  (c/on-nodes test [host] (fn [_ _] (es-db/kill-node!) (es-db/wipe-data!))))

(defn restart-fresh!
  "Starts `host` on empty storage without --bootstrap-group and returns its new member id."
  [test host]
  (es-db/update-flags! test host assoc :hold? false :bootstrap? false)
  (c/on-nodes test [host] (fn [t n] (es-db/start-node! t n)))
  (es-db/await-id! host 60000))

(defn release-hold!
  "Ends the hold that `stop-and-wipe!` set, and starts the node, if the hold is still set. A
  scenario that stops early calls this so that the node does not stay down for the rest of the
  run. When `stop-and-wipe!` completed, the node has empty storage and comes up under a new id.
  When the wipe threw, the node may have lost part of its data, so the id that it comes back
  under is not known."
  [test host]
  (when (:hold? (es-db/node-flags test host))
    (es-db/update-flags! test host assoc :hold? false)
    (c/on-nodes test [host] (fn [t n] (es-db/start-node! t n)))))

(defn- release-hold-logged!
  "`release-hold!`, where a failure is logged with the node's name and does not replace the
  error that the scenario is already handling."
  [test host]
  (try (release-hold! test host)
       (catch InterruptedException e (throw e))
       (catch Exception e (warn e "could not release the hold on" host))))

(defn recycle!
  "Turns a removed member into a spare: wipes it and restarts it with the voters as peers. Records
  its new id."
  [test acc host hosts]
  (let [start (now-ns)]
    (try
      (stop-and-wipe! test host)
      (refresh-peers! test hosts)
      (let [new-id (restart-fresh! test host)]
        (swap! acc conj {:action :recycle :node host :new-id new-id :outcome :ok
                         :start-ns start :end-ns (now-ns)}))
      (finally (release-hold-logged! test host)))))

(defn- current-view [test]
  (view (poll-nodes (:nodes test))))

(defn- sync-peers!
  "Makes the flags atom list the voters that the cluster shows now."
  [test]
  (let [v (current-view test)]
    (when (:leader v)
      (refresh-peers! test (voter-hosts v)))))

;; ---------------------------------------------------------------------------------------------
;; Scenarios

(defn promote-then-remove!
  "Promotes `spare`, then removes a voter and recycles it. `victim` is :leader, :follower or
  :spare. With `dup?` each request is concurrent and repeated."
  [test acc {:keys [spare spare-id victim dup?]}]
  (let [v1 (current-view test)]
    (if (nil? (:leader v1))
      (skip! acc :promote-then-remove "no leader")
      (let [hosts1  (voter-hosts v1)
            cands   (into [(:leader v1)] (remove #{(:leader v1)} hosts1))
            promote (request! acc dup? :promote cands (admin-route "promote-learners") [spare-id]
                              {:ids #{spare-id} :host spare
                               :voters-before (:voters v1)
                               :voters-intended (conj (:voters v1) spare-id)})]
        (when (= :ok (:outcome promote))
          (let [v2     (current-view test)
                leader (:leader v2)
                hosts2 (voter-hosts v2)
                target (case victim
                         :spare    spare
                         :leader   leader
                         :follower (first (shuffle (remove #{leader spare} hosts2))))
                tid    (when target (host->id (:nodes v2) target))]
            (if (or (nil? leader) (nil? tid))
              (skip! acc :promote-then-remove "no victim or no leader after the promotion")
              (let [cands2     (into [leader] (remove #{leader} hosts2))
                    removal    (request! acc dup? :remove-voters cands2
                                         (admin-route "remove-voters") [tid]
                                         {:ids #{tid} :host target
                                          :voters-before (:voters v2)
                                          :voters-intended (disj (:voters v2) tid)
                                          :ask (remove #{target} hosts2)})]
                (when (= :ok (:outcome removal))
                  (recycle! test acc target (remove #{target} hosts2)))
                (sync-peers! test)))))))))

(defn rotate!
  "Brings a spare into the group and takes a voter out: add-learner, promote-learners, then
  remove-voters of a follower, of the leader, or of the spare itself. The removed node is wiped and
  becomes a spare. `opts` has :victim and :dup?."
  [test acc {:keys [victim dup?] :as opts}]
  (let [polls  (poll-nodes (:nodes test))
        v      (view polls)
        hosts  (voter-hosts v)
        spare  (first (shuffle (remove hosts (keys polls))))
        spare-id (get-in polls [spare :id])]
    (cond
      (nil? (:leader v)) (skip! acc :rotate "no leader")
      (nil? spare)       (skip! acc :rotate "no node outside the voter set answers")
      (nil? spare-id)    (skip! acc :rotate "the spare reported no member id")
      :else
      (let [cands    (into [(:leader v)] (remove #{(:leader v)} hosts))
            add      (request! acc dup? :add-learner cands (admin-route "add-learner")
                               {:id spare-id :base_url (raft-url spare)}
                               {:ids #{spare-id} :host spare
                                :voters-before (:voters v) :voters-intended (:voters v)})]
        (when (= :ok (:outcome add))
          (promote-then-remove! test acc (assoc opts :spare spare :spare-id spare-id)))
        (info "rotate" victim "done")))))

(defn await-convergence!
  "Waits up to `timeout-ms` until the leader's voters include `new-id` and `host` itself reports
  that same voter set. Records whether that happened."
  [test acc host new-id timeout-ms]
  (let [start    (now-ns)
        deadline (+ (now-ms) timeout-ms)]
    (loop []
      (let [polls      (poll-nodes (:nodes test))
            v          (view polls)
            mine       (get polls host)
            converged? (boolean (and (:leader v)
                                     (contains? (:voters v) new-id)
                                     mine
                                     (= new-id (:id mine))
                                     (= [(:voters v)] (:configs mine))))]
        (if (or converged? (> (now-ms) deadline))
          (swap! acc conj {:action :await-convergence :node host :new-id new-id
                           :converged? converged? :outcome (if converged? :ok :info)
                           :start-ns start :end-ns (now-ns)})
          (do (Thread/sleep 1000) (recur)))))))

(defn wipe-rejoin!
  "The ADR 0007 operator procedure for a follower: stop it and wipe its storage, remove its old id
  on the leader, restart it without --bootstrap-group, read its new id, then add-learner and
  promote-learners, and wait for the node to report the new membership."
  [test acc]
  (let [v     (current-view test)
        hosts (voter-hosts v)
        victim (first (shuffle (remove #{(:leader v)} hosts)))]
    (if (or (nil? (:leader v)) (nil? victim) (< (count hosts) 3))
      (skip! acc :wipe-rejoin "no leader, no follower, or fewer than three voters")
      (let [old-id    (host->id (:nodes v) victim)
            remaining (remove #{victim} hosts)
            cands     (into [(:leader v)] (remove #{(:leader v)} remaining))]
        ;; Whatever happens, the finally clause ends the hold, so that an abandoned or failed
        ;; procedure does not leave the node down for the rest of the run.
        (try
          (stop-and-wipe! test victim)
          (let [removal (loop [tries 0]
                          (let [r (run-step! acc :remove-voters cands (admin-route "remove-voters")
                                             [old-id]
                                             {:ids #{old-id} :host victim
                                              :voters-before (:voters v)
                                              :voters-intended (disj (:voters v) old-id)})]
                            (if (and (not= :ok (:outcome r)) (< tries 2))
                              (recur (inc tries))
                              r)))]
            (if (not= :ok (:outcome removal))
              (swap! acc conj {:action :abandon-rejoin :node victim :old-id old-id :outcome :info
                               :start-ns (now-ns) :end-ns (now-ns)})
              (let [start    (now-ns)
                    _        (refresh-peers! test remaining)
                    new-id   (restart-fresh! test victim)
                    without  (disj (:voters v) old-id)
                    add      (run-step! acc :add-learner cands (admin-route "add-learner")
                                        {:id new-id :base_url (raft-url victim)}
                                        {:ids #{new-id} :host victim
                                         :voters-before without :voters-intended without})]
                (when (= :ok (:outcome add))
                  (let [promote (run-step! acc :promote cands (admin-route "promote-learners")
                                           [new-id]
                                           {:ids #{new-id} :host victim
                                            :voters-before without
                                            :voters-intended (conj without new-id)})]
                    (swap! acc conj {:action :rejoin :node victim :old-id old-id :new-id new-id
                                     :outcome (:outcome promote)
                                     :start-ns start :end-ns (now-ns)})
                    (when (= :ok (:outcome promote))
                      (await-convergence! test acc victim new-id 60000))))
                (sync-peers! test))))
          (finally (release-hold-logged! test victim)))))))

(defn init-again!
  "Calls /init on a node that already holds the group. The server must answer with
  initialized: false. The test checks only that answer. It does not compare the membership or
  the metrics from before and after the call."
  [test acc]
  (let [v     (current-view test)
        hosts (vec (voter-hosts v))]
    (if (empty? hosts)
      (skip! acc :init-again "no voter answers")
      (let [host (rand-nth hosts)]
        (run-step! acc :init [host] (admin-route "init") [] {:host host})))))

(defn run-scenario!
  "Runs the scenario named by `scenario` and adds its steps to `acc`."
  [test acc scenario]
  (case scenario
    :rotate-follower     (rotate! test acc {:victim :follower})
    :rotate-leader       (rotate! test acc {:victim :leader})
    :rotate-follower-dup (rotate! test acc {:victim :follower :dup? true})
    :wipe-rejoin         (wipe-rejoin! test acc)
    :init-again          (init-again! test acc)
    (throw (ex-info (str "unknown membership scenario " (pr-str scenario))
                    {:scenario scenario}))))
