# HybridStore

A distributed in-memory key-value store written in Go. Three nodes keep copies of the same data using **Raft**, track each other with **gossip**, and can be watched and controlled from a web dashboard.

## Features

- Automatic leader election and majority-based log replication
- Gossip membership that marks nodes Alive, Suspect or Dead
- State saved to disk and replayed when a node restarts
- Dashboard to save and delete keys, view logs, and stop or start nodes

## How it works

The gateway starts the three nodes and serves the dashboard.

| Part | Port | Role |
| --- | --- | --- |
| Gateway | `8080`, or the `PORT` variable | Website and API |
| Node1, Node2, Node3 | `8081`, `8082`, `8083` | Raft and gossip |

Writes go to the leader and are committed once at least two of the three nodes have them. If the leader stops, the other two elect a new one.

## Run locally

You need Go 1.22 or newer.

**Windows (PowerShell)**

```powershell
go build -o node.exe .
$env:PORT="9090"
go run ./gateway
```

**Linux or macOS**

```sh
go build -o node .
PORT=9090 go run ./gateway
```

Open http://localhost:9090. Press `Ctrl+C` to stop. Do not start the nodes separately while the gateway is running.

## Try it

1. Save a key.
2. Stop the leader and watch a new one take over.
3. Save another key.
4. Start the stopped node and watch it catch up.
5. Stop two nodes: new writes can no longer be committed.

## API

| Request | Purpose |
| --- | --- |
| `GET /api/cluster` | Status, members and log of every node |
| `POST /api/set` (`key`, `value`) | Save a key |
| `POST /api/delete` (`key`) | Delete a key |
| `POST /api/node` (`id`, `action=stop` or `start`) | Stop or start a node |

Each node also offers `/status`, `/get`, `/set`, `/delete` and `/members` on its own port. `/get` reads that node's local copy, which may be slightly behind.

## Project layout

```
main.go      starts one node
raft/        election, replication and gossip
server/      HTTP handlers for a node
store/       key-value map
gateway/     launcher, API and dashboard
data/        saved state (created at run time)
```

To reset the cluster, stop everything and delete `data/`.

## Deploy on Render

1. Push the project to a GitHub repository.
2. In Render, create a **Web Service** from that repository. It uses the `Dockerfile`.
3. Choose an instance type and deploy.

On the free instance type, saved data is lost when the service restarts or sleeps.

## Limitations

This is an educational project with a fixed three-node cluster on a single machine. It has no authentication or TLS, so anyone who can open the dashboard can change data and stop nodes. It also has no log compaction, dynamic membership, request deduplication or linearizable follower reads.
