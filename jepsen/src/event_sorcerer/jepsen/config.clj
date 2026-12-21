(ns event-sorcerer.jepsen.config
  "Constants shared by the database, client and checker.")

(def group
  "The id of the one group under test. It matches the es-id of group.created in
  resources/bootstrap.bundle."
  "2ed425bb-1165-4059-8188-37560e9bc427")

(def port "The HTTP port that every node listens on." 9000)

(def topics "The topics that the workload appends to." ["jepsen-a" "jepsen-b" "jepsen-c"])

(def projection
  "The projection type that the mixed-consensus workload upserts rows into. It is declared with
  `consensus: optional` in resources/bootstrap.bundle."
  "jepsen_rows")

(def chain-topic
  "The topic that the chain-purge scenario writes its chains and decoys to. Only that scenario reads
  it back."
  "jepsen-chain")

(def evict-topic "The reserved topic that holds purge requests, progress and completions." "es.evict")

(def chain-link "The link key that chain members use, and that a purge request walks." "logical")

(def decoy-link "The link key of a decoy that links to a chain root. A purge must not follow it." "audit")

(def acks-topic "The reserved topic that acks are published to and stored in." "es.acks")

(def consumers-type
  "The reserved projection type that holds one row per consumer: the position of the highest event
  that the consumer acked. The server writes it from acks, in apply."
  "es.consumers")

(def consumer-ids
  "The consumer that acks each topic's events: a map of topic to a fixed UUID in hyphenated
  lowercase form, which is also the id of the consumer's row. One consumer per topic lets the
  checker tell consumers apart."
  (zipmap topics
          ["c0a5e000-0000-4000-8000-000000000001"
           "c0a5e000-0000-4000-8000-000000000002"
           "c0a5e000-0000-4000-8000-000000000003"]))

;; A namespace-level atom, as for catch-up-target.
(def ack-targets
  "The acknowledged writes that an :ack may ack, as a vector of {:topic :id}. The client adds a
  write once it is acknowledged, and only when the write has no TTL (an ack of an expired event
  moves no position) and no :size."
  (atom []))

(def bootstrap-node "The node that creates the group, as dev-cluster does with node-a." "n1")

;; A namespace-level atom rather than a test-map entry, so that Jepsen does not try to serialize it
;; into the store.
(def catch-up-target
  "The node that the checkpoint scenarios have made fall behind or wiped, or nil. The nemesis sets
  it; :peek operations read it, so that clients read from the catching-up node."
  (atom nil))

(def max-bundle-bytes
  "The `--max-bundle-bytes` that db.clj passes to every node. The server's default is 64 MiB, which
  is too large to send on a Jepsen timescale, so the test pins a smaller limit that it knows."
  (* 2 1024 1024))

(def large-sizes
  "Body lengths, in bytes, of the large writes under --large-payloads. A body over the limit is
  refused with a 413. The bundle that the server decodes is the body plus the envelope headers, so
  a body at the limit is refused with a 400 instead. The largest accepted body therefore keeps
  4 KiB of headroom."
  [(- max-bundle-bytes 4096)          ; just within the limit
   (* 600 1024)                       ; above 512 KiB
   (+ max-bundle-bytes 1)             ; one byte over
   (+ max-bundle-bytes (* 64 1024))]) ; well over

(defn over-limit? [size] (> size max-bundle-bytes))

(def id-length "The length of an id, which is the whole body of a small write." 36)

(defn payload
  "The body of a write. With no `size`, the id. Otherwise the id, a colon, and `x` up to `size`
  bytes, so that a read can check the length and the content from the id alone."
  [id size]
  (if size
    (let [head (str id ":")]
      (str head (String. (char-array (- size (count head)) \x))))
    id))

(def node-counts "The cluster sizes that the test supports." #{3 5})

(def default-node-count 3)

(def membership-node-count
  "The cluster size in membership mode: `membership-voter-count` voters and the rest spares."
  5)

(def membership-voter-count
  "In membership mode, n1 to n3 are the voters. The other nodes are spares: they are in no other
  node's --group list and join only through add-learner."
  3)

(defn node-names
  "The hostnames n1 to n`count`, which are the services in docker-compose.yml."
  [count]
  (mapv #(str "n" %) (range 1 (inc count))))

(defn sleep!
  "Sleeps for `ms` milliseconds. The chain-purge code and the cleanup poll wait through this
  function, so that their tests can replace the waiting."
  [ms]
  (Thread/sleep (long ms)))
