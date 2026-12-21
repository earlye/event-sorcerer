(defproject event-sorcerer-jepsen "0.1.0"
  :description "Jepsen safety test for Event Sorcerer"
  :main event-sorcerer.jepsen.core
  :source-paths ["src"]
  :test-paths ["test"]
  :jvm-opts ["-Djava.awt.headless=true"]
  :dependencies [[org.clojure/clojure "1.11.1"]
                 [jepsen "0.3.5"]
                 [cheshire "5.12.0"]])
