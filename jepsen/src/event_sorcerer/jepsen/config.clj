(ns event-sorcerer.jepsen.config
  "Constants shared by the database, client and checker.")

(def group
  "The id of the one group under test. It matches the es-id of group.created in
  resources/bootstrap.bundle."
  "2ed425bb-1165-4059-8188-37560e9bc427")

(def port "The HTTP port that every node listens on." 9000)

(def topics "The topics that the workload appends to." ["jepsen-a" "jepsen-b" "jepsen-c"])

(def bootstrap-node "The node that creates the group, as dev-cluster does with node-a." "n1")
