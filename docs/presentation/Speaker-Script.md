# Sharded-Docstore — Speaker Script

15 slides · target 8–10 minutes. Timings assume ~140 words per minute.

**Total: 1116 words ≈ 8.0 minutes** (about 32 s per slide).

## Slide 1 — Title  _(~29 s)_

Good morning. We are Team 50, and our project is Sharded-Docstore, a distributed document database we built from scratch in Python, inspired by how MongoDB runs a sharded cluster. In the next few minutes we will show why such a system is needed, how we split and copy data, how we survive a crashed server without losing data, and what we measured. Let's start with the problem.

## Slide 2 — Problem  _(~32 s)_

A single database server has three problems. Its CPU, memory and disk limit how much work it can do. It is a single point of failure: if it crashes, everything is down. And data keeps growing until it no longer fits. The answer is to split data across machines, called sharding, and to keep copies, called replication. Our goal was a database that does both and never loses a write it has already confirmed.

## Slide 3 — Objectives  _(~25 s)_

We had six objectives: partition data by key range, replicate every shard synchronously, store data durably with a write-ahead log and snapshots, fail over automatically, answer queries that span all shards, and move key ranges between shards while the system runs. All six are implemented and covered by tests, including crash-injection tests. Here is how they fit together.

## Slide 4 — Architecture  _(~33 s)_

Clients only talk to the router. It holds no data; it looks up which shard owns a document ID and forwards the request. Below are three shards, each with one primary that accepts writes and one follower that keeps a synchronous copy. The coordinator owns the shard map, receives heartbeats, grants leases, and runs failover and migration. In Docker that is exactly eight containers: one router, one coordinator and six storage nodes, all on one host.

## Slide 5 — Sharding  _(~36 s)_

Every document has an integer ID up to two to the sixty-three. We split that space into three equal ranges, one per shard. The router finds the range containing the ID and sends the request there: document 42 goes to shard zero, a very large ID to shard one or two. Each shard stores only its own range. The coordinator checks there are no gaps or overlaps, and every map entry carries a version and an ownership epoch, which we use later for safety.

## Slide 6 — Replication  _(~39 s)_

Each shard has exactly one primary and one follower. The primary writes the operation to its log on disk, then sends it to the follower. The follower checks the term and sequence number, writes and syncs it, and acknowledges. Only then does the primary apply it and reply committed. So a write counts once it is on the follower's disk. If the acknowledgement is late, the client gets outcome unknown and can retry with the same request ID. If the follower is down, we reject writes instead of risking data.

## Slide 7 — Write path  _(~32 s)_

Here is one insert. The client sends a JSON document with a request ID. The router checks the API key, finds the shard, and attaches the range's epoch. The primary takes the shard lock and checks its lease, the epoch, duplicates, and that its follower is in sync. Then it logs the write, replicates it, gets the acknowledgement, applies it and returns 201 committed. Every committed write costs two disk syncs, which matters for performance.

## Slide 8 — Storage  _(~33 s)_

Each node keeps documents in memory, with a SortedDict index for range scans. Durability comes from the write-ahead log: one JSON line per operation with a sequence number, a SHA-256 identity and a CRC32 checksum, synced on every append. Every thousand operations or sixty seconds we write an atomic snapshot. On restart the node loads the snapshot and replays newer log records. A half-written last line is cut off; real corruption makes the node refuse to start.

## Slide 9 — Queries  _(~33 s)_

Queries on other fields use scatter-gather. The router validates the filter and sends it to the relevant shards in parallel. Each shard filters and sorts its own documents and returns its top results plus a count. The router merges these with a heap and applies global sorting and pagination. If the filter pins the document ID, only the owning shard is asked. In our tests a key read took about 0.8 milliseconds, a scatter-gather query about 2.6.

## Slide 10 — Failover  _(~35 s)_

Primaries send a heartbeat every second, renewing a three-second lease. When a primary crashes, after five seconds of silence the coordinator declares it failed. It checks the follower is in sync, waits until the old lease has expired plus a margin, increases the term and epochs durably, and promotes the follower. Three things prevent two primaries: the lease stops the old one serving first, the term makes the follower reject its writes, and the epoch rejects requests routed with an old map.

## Slide 11 — Recovery  _(~31 s)_

When the crashed primary returns, it never resumes as primary by itself; its log may contain writes that never reached the follower. It registers as a follower, compares its log with the new primary entry by entry, and cuts off everything after the last match. Those entries were never confirmed to any client, so nothing acknowledged is lost. It then catches up and becomes a synced follower, and the shard accepts writes again.

## Slide 12 — Migration  _(~33 s)_

Live migration moves a key range between shards while the cluster runs. The source copies the range in pages, invisible on the destination. Catch-up replays writes made during the copy. Then writes to that range pause briefly while the router retries them, the last entries are applied, and SHA-256 checksums are compared. If they match, the coordinator flips the shard map; that is the commit point. Our measured write pause was only 44 to 65 milliseconds.

## Slide 13 — Results  _(~34 s)_

We used Python 3.11, asyncio and FastAPI, about twelve thousand lines, deployed with Docker Compose and tested with pytest: 440 tests pass. The benchmarks run all components in one process with real disk syncs but no network. Throughput stays around 70 to 90 operations per second because writes need two disk syncs and are serialized per shard. Key reads are under a millisecond, failover took 628 milliseconds including a 600 millisecond detection timeout, and migration pauses stay below 66 milliseconds.

## Slide 14 — Demo  _(~26 s)_

Here is the system running: the eight containers, an insert returning committed, a read from the primary, a follower read showing its lag, a query merged across shards, and the cluster status after a primary was stopped, showing the follower promoted under a new term. Behind this are over four hundred tests, including crashes at five points in the write path.

## Slide 15 — Conclusion  _(~28 s)_

To conclude, we built a working distributed document database with range sharding, synchronous replication, a durable log, automatic failover with fencing, recovery, distributed queries and live migration. With two replicas and one coordinator, we chose safety over write availability. Future work is a replicated coordinator, more replicas with quorum writes, automatic shard addition and load balancing, and transactions. Thank you, we are happy to take questions.
