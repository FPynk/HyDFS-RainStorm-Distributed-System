# HyDFS & RainStorm – Distributed Systems MPs

This repository consolidates all four distributed systems MPs into a single codebase.  
Each MP builds on the previous one to form an end-to-end distributed system running across multiple VMs.

- **MP1 – dgrep:** distributed `grep` over TCP
- **MP2 – Membership:** SWIM/gossip-style group membership and failure detection over UDP
- **MP3 – HyDFS:** ring-partitioned, replicated distributed file store
- **MP4 – RainStorm:** streaming/pipe engine built on top of HyDFS and the membership service

The code is written in **Go** and assumes a cluster of machines (e.g., 10 VMs) reachable over the network.

---

## Repository layout

- `Specs/`  
  Original MP specifications and starting instructions (what each MP was required to do, grading constraints, etc.).

- `Reports/`  
  Written design and evaluation reports for each MP (architecture decisions, experiments, graphs, and conclusions).

- `tmux/` (or similar folder for tmux scripts)  
  Helper scripts to start, stop, and monitor processes across 10 VMs using `tmux`.  
  Use these when you want to bring up membership, HyDFS, or RainStorm across the whole cluster for demos or testing.

- `MP1/`  
  Code for the distributed `grep` client/server.

- `MP2/`  
  Code for the membership and failure detection service.

- `MP3/`  
  Code for HyDFS, the distributed file store.

- `MP4/`  
  Code for RainStorm, the streaming engine.

Adjust the folder names above if they differ (e.g., `mp1/` vs `MP1/`).

---

## MP1 – dgrep (Distributed grep)

**Goal:** Run `grep`-style searches across multiple machines in parallel.

- **How it works**
  - A Go **client** parses grep-style arguments and connects to a set of servers over **TCP**.
  - Each **server** shells out to the local `grep` binary for simplicity and performance, returning matches to the client.
  - The client aggregates results and supports both full matches and count-only queries.
  - Timeouts and error handling prevent the client from hanging if a server is down or slow.

- **Concepts / tech**
  - TCP sockets, request/response protocols
  - Fan-out/fan-in concurrency
  - Basic fault tolerance and timeouts

---

## MP2 – Membership & Failure Detection

**Goal:** Maintain a consistent view of which nodes are alive, suspected, or dead in the cluster.

- **How it works**
  - Each node runs a **UDP** server that exchanges membership messages (join, leave, updates) with others.
  - Uses a SWIM-style protocol with **gossip** and **incarnation numbers** to converge on a shared membership list.
  - Optional **suspicion mode** (ALIVE → SUSPECT → DEAD) reduces false positives under packet loss.
  - Provides commands to inspect membership, change modes, and measure detection times.

- **Concepts / tech**
  - Gossip protocols, SWIM
  - Failure detection and suspicion
  - Eventual consistency and convergence

---

## MP3 – HyDFS (Distributed File Store)

**Goal:** Store files across the cluster with replication and fault tolerance.

- **How it works**
  - Uses the MP2 membership list to build a **ring** and assign file responsibility.
  - Each file is stored with **RF = 3** (primary + two successors on the ring).
  - Writes (create/append) go through a **source node** that assigns a global block order, writes locally, and replicates to peers.
  - A write is considered committed after a **quorum** of replicas (2/3) have stored the block.
  - On membership changes, HyDFS triggers **re-replication** to maintain RF when nodes join/leave.

- **Concepts / tech**
  - Consistent hashing / rings
  - Replication, quorum writes, durability
  - Re-replication after failures

---

## MP4 – RainStorm (Streaming Engine)

**Goal:** Run streaming/pipe-style data processing jobs over data stored in HyDFS.

- **How it works**
  - A **Leader** process orchestrates jobs, reads input from HyDFS, and writes final results.
  - Each machine runs a **Mother** process that manages worker **Task** processes.
  - The Leader assigns tuples (e.g., `<key, value>`) to Tasks using **keyed partitioning** (hash by key).
  - Simple backpressure is implemented by limiting in-flight tuples between stages.
  - The system can collect per-stage stats and (optionally) adjust parallelism.

- **Concepts / tech**
  - Streaming dataflow pipelines
  - Keyed partitioning and per-stage parallelism
  - Backpressure and basic autoscaling ideas

---

## Tech stack

- **Language:** Go (Go 1.x)
- **Networking:** TCP (MP1), UDP (MP2)
- **Concurrency:** goroutines, channels
- **Coordination:** gossip/SWIM membership, ring partitioning
- **Storage:** file-based blocks in HyDFS (no external DB)
- **Tooling:** `tmux` scripts for multi-VM runs, shell scripts for tests and experiments

---