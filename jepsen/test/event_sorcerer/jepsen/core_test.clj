(ns event-sorcerer.jepsen.core-test
  (:require [clojure.test :refer [deftest is]]
            [event-sorcerer.jepsen.core :as core]))

(deftest parse-faults-test
  (is (= #{:partition :kill :bridge} (core/parse-faults "partition,kill,bridge")))
  (is (= #{:partition :kill} (core/parse-faults " partition , kill ,,")))
  (is (= #{} (core/parse-faults ""))))
