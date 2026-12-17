(ns event-sorcerer.jepsen.client
  "The workload's client. A :write publishes one event to one topic with POST /events/v1/{group},
  following not-the-leader answers and retrying an indeterminate attempt with the same es-id. A
  :read returns every topic's ids, in the order that this node stores them. A read marked :final
  (after the last heal) tries for up to a minute; any other read is one attempt, and a node that
  is down, paused or partitioned makes it :fail, which is no violation."
  (:require [event-sorcerer.jepsen.config :as config]
            [event-sorcerer.jepsen.http :as http]
            [jepsen.client :as client])
  (:import (java.net ConnectException URI)))

(def attempt-timeout-ms "How long one HTTP attempt may take." 3000)
(def write-deadline-ms "How long one write keeps trying before it gives up." 15000)
(def read-timeout-ms "How long one read of one topic may take during the run." 3000)
(def final-read-timeout-ms "How long one read of one topic may take after the last heal." 10000)

(defn now-ms [] (System/currentTimeMillis))

(defn parse-outcome
  "The es-outcome of the first part of a publish response: applied, duplicate or rejected."
  [body]
  (second (re-find #"(?mi)^es-outcome:\s*(\w+)" body)))

(defn parse-ids
  "The es-id of every part of a topic read, in the order that the node returned them."
  [body]
  (mapv second (re-seq #"(?mi)^es-id:\s*([0-9a-fA-F-]{36})" body)))

(defn publish
  "One attempt to publish `id` to `topic` through `node`."
  [node topic id]
  (http/request :post
                (str (http/base-url node config/port) "/events/v1/" config/group)
                {"es-event-kind" "jepsen.appended"
                 "es-id"         id
                 "es-topic"      topic
                 "es-ttl"        "null"
                 "content-type"  "text/plain"}
                id
                attempt-timeout-ms))

(defn other-node [test node]
  (rand-nth (or (seq (remove #{node} (:nodes test))) [node])))

(defn write!
  "Publishes until the write is acknowledged, refused, or out of time.

  A 503 means that the node is not the leader and proposed nothing, so it is safe to try elsewhere
  without counting as a retry. A timeout, a reset connection or a 5xx other than 503 leaves it
  unknown whether the entry committed. The write then goes on with the same es-id, and the op is
  marked :retried. If time runs out with the outcome still unknown, the op is :info."
  [test op start-node]
  (let [{:keys [topic id]} (:value op)
        deadline (+ (now-ms) write-deadline-ms)]
    (loop [node start-node
           uncertain? false]
      (if (> (now-ms) deadline)
        (if uncertain?
          (assoc op :type :info :error :timeout :retried true)
          (assoc op :type :fail :error :no-leader))
        (let [result (try (publish node topic id)
                          (catch ConnectException e {:definitely-not-sent (str e)})
                          (catch InterruptedException e (throw e))
                          (catch Exception e {:unknown (str e)}))
              {:keys [status body location]} result]
          (cond
            (:definitely-not-sent result)
            (do (Thread/sleep 200) (recur (other-node test node) uncertain?))

            (:unknown result)
            (do (Thread/sleep 200) (recur (other-node test node) true))

            (= 200 status)
            (let [outcome (parse-outcome body)]
              (case outcome
                ("applied" "duplicate") (assoc op :type :ok :retried uncertain? :outcome outcome)
                "rejected" (assoc op :type :fail :error :rejected :body body)
                (assoc op :type :info :error :unparseable-response :body body)))

            (and (#{307 308} status) location)
            (let [target (.getHost (URI. location))]
              (recur (if (seq target) target (other-node test node)) uncertain?))

            (= 503 status)
            (do (Thread/sleep 200) (recur (other-node test node) uncertain?))

            (<= 400 status 499)
            (assoc op :type (if uncertain? :info :fail) :error :client-error :status status
                   :body body :retried uncertain?)

            :else
            (do (Thread/sleep 200) (recur (other-node test node) true))))))))

(defn read-topic
  "Every id in `topic` as `node` stores it. Throws unless the node answers 200."
  [node topic timeout-ms]
  (let [{:keys [status body]}
        (http/request :get
                      (str (http/base-url node config/port) "/topics/v1/" config/group "/" topic)
                      {} nil timeout-ms)]
    (if (= 200 status)
      (parse-ids body)
      (throw (ex-info "topic read failed" {:node node :topic topic :status status})))))

(defn read-once!
  "One attempt to read every topic from this node, for a read during the run. The read is :fail
  when the node cannot answer, because a read changes nothing, so a failed one is certain not to
  have shown anything."
  [op node]
  (try (assoc op :type :ok
              :value {:node node
                      :topics (into {} (map (fn [t] [t (read-topic node t read-timeout-ms)]))
                                    config/topics)})
       (catch InterruptedException e (throw e))
       (catch Exception e (assoc op :type :fail :error (str e) :node node))))

(defn read!
  "Reads every topic from this node, trying again for up to a minute, because right after a heal
  the node may still be catching up."
  [op node]
  (loop [tries 0]
    (let [result (try {:topics (into {} (map (fn [t] [t (read-topic node t final-read-timeout-ms)])) config/topics)}
                      (catch Exception e {:error (str e)}))]
      (cond
        (:topics result) (assoc op :type :ok :value {:node node :topics (:topics result)})
        (< tries 30) (do (Thread/sleep 2000) (recur (inc tries)))
        :else (assoc op :type :fail :error (:error result))))))

(defrecord Client [node]
  client/Client
  (open! [this _test node] (assoc this :node node))
  (setup! [_this _test])
  (invoke! [_this test op]
    (case (:f op)
      :write (write! test op node)
      :read  (if (:final op) (read! op node) (read-once! op node))))
  (teardown! [_this _test])
  (close! [_this _test]))

(defn client [] (->Client nil))
