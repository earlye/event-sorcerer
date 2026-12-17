(ns event-sorcerer.jepsen.config
  "Constants shared by the database, client and checker.")

(def group
  "The id of the one group under test. It matches the es-id of group.created in
  resources/bootstrap.bundle."
  "2ed425bb-1165-4059-8188-37560e9bc427")

(def port "The HTTP port that every node listens on." 9000)

(def topics "The topics that the workload appends to." ["jepsen-a" "jepsen-b" "jepsen-c"])

(def bootstrap-node "The node that creates the group, as dev-cluster does with node-a." "n1")

(def node-counts "The cluster sizes that the test supports." #{3 5})

(def default-node-count 3)

(defn node-names
  "The hostnames n1 to n`count`, which are the services in docker-compose.yml."
  [count]
  (mapv #(str "n" %) (range 1 (inc count))))
