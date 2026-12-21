(ns event-sorcerer.jepsen.http
  "A small HTTP client over java.net.http, so that the test needs no extra dependency. It never
  follows redirects: the caller decides what a 307 means."
  (:require [cheshire.core :as json])
  (:import (java.net URI)
           (java.net.http HttpClient HttpClient$Redirect HttpClient$Version HttpRequest HttpRequest$Builder
                          HttpRequest$BodyPublishers HttpResponse HttpResponse$BodyHandlers)
           (java.time Duration)))

(def ^HttpClient client
  (-> (HttpClient/newBuilder)
      (.version HttpClient$Version/HTTP_1_1)
      (.followRedirects HttpClient$Redirect/NEVER)
      (.connectTimeout (Duration/ofSeconds 2))
      (.build)))

(defn request
  "Sends one request and returns {:status :body :location}. Throws on connection failure and on
  timeout. `headers` is a map of string to string."
  [method url headers body timeout-ms]
  (let [^HttpRequest$Builder builder (HttpRequest/newBuilder (URI/create url))]
    (.timeout builder (Duration/ofMillis timeout-ms))
    (doseq [[k v] headers]
      (.header builder (str k) (str v)))
    (if (= method :post)
      (.POST builder (HttpRequest$BodyPublishers/ofString (or body "")))
      (.GET builder))
    (let [^HttpResponse resp (.send client (.build builder) (HttpResponse$BodyHandlers/ofString))]
      {:status   (.statusCode resp)
       :body     (str (.body resp))
       :location (.orElse (.firstValue (.headers resp) "location") nil)})))

(defn post-json
  "POSTs `body`, encoded as JSON, to `url`. Returns {:status :body :location}, and throws as
  `request` does."
  [url body timeout-ms]
  (request :post url {"content-type" "application/json"} (json/generate-string body) timeout-ms))

(defn base-url [node port]
  (str "http://" node ":" port))

(defn get-json
  "GETs `url` and parses a 200 response as JSON with keyword keys. Returns nil on any other
  status or on any failure."
  [url timeout-ms]
  (try
    (let [{:keys [status body]} (request :get url {} nil timeout-ms)]
      (when (= 200 status)
        (json/parse-string body true)))
    (catch Exception _ nil)))
