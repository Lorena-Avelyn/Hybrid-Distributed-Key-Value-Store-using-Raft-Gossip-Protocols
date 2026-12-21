# Hybrid Distributed In-Memory Key-Value Store (Raft core)

This project runs three Raft nodes as separate Go processes on one machine.

## Run

Open three terminals in this directory:

```powershell
go run . Node1 8081
```

```powershell
go run . Node2 8082
```

```powershell
go run . Node3 8083
```

Wait for one node to become leader. The leader is elected automatically.

## HTTP endpoints

- `GET /status` — node role, term, commit index and last log index
- `GET /set?key=name&value=Sharon` — append and commit a SET through a majority
- `GET /get?key=name` — read this node's locally applied value
- `GET /delete?key=name` — append and commit a DELETE through a majority

SET and DELETE are accepted only by the current leader. GET is a local read and may be stale on a follower during replication; it is not a linearizable read.

## Persistence

Each node stores its Raft term, vote, log and commit index in `data/raft_<NodeID>.json`. The key-value store is rebuilt from committed log entries when that node restarts. To start a completely fresh cluster, stop all nodes and delete the `data` directory.

## Raft features in this implementation

- randomized election timeouts and RequestVote RPCs
- candidate log freshness checks and one vote per term
- leader heartbeats using AppendEntries
- previous-log index/term validation and conflict repair
- per-follower `nextIndex` and `matchIndex` catch-up
- majority replication and current-term commit rule
- replicated SET and DELETE state-machine commands
- term/log/commit persistence and state-machine replay after restart
- mutex protection for shared node and key-value state

## Scope

This is an educational Raft implementation for a fixed three-node cluster. It does not implement dynamic membership changes, log compaction/snapshots, client request deduplication, authentication/TLS, or linearizable follower reads. Gossip and the dashboard are not included in this Raft-focused build.

## Dashboard

    go build -o node.exe .     # Linux/macOS: go build -o node .
    go run ./gateway

Open http://localhost:8080. The gateway starts all three nodes, so do not start them separately.
The dashboard and gossip are now included (this replaces the note under Scope).

## Deploy (Render)

1. Push this folder to a GitHub repository.
2. In Render, create a new Web Service from that repository. It detects the Dockerfile.
3. Pick an instance type and deploy.
