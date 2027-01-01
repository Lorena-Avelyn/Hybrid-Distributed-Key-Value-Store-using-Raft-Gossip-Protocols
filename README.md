# Hybrid Distributed Key-Value Store Using Raft & Gossip Protocols

A fault-tolerant, distributed in-memory key-value store built using **Go (Golang)**. The system consists of three interconnected nodes that maintain consistent copies of data using the **Raft Consensus Algorithm** and monitor cluster membership through the **Gossip Protocol**.

A centralized gateway provides a web-based dashboard to interact with the cluster, manage data, monitor node health, and simulate node failures.

## Team members
  Swetha A
  Anisha V
  Lorena Avelyn R

## 🚀 Features

- **Leader Election:** Automatically elects a leader using the Raft consensus algorithm.
- **Log Replication:** Replicates write operations across nodes using majority-based consensus.
- **Fault Tolerance:** Continues operating even when one node becomes unavailable.
- **Gossip Membership:** Monitors cluster members and classifies nodes as `Alive`, `Suspect`, or `Dead`.
- **Persistent Storage:** Saves node state to disk and restores it after restarts.
- **Automatic Recovery:** Restarts failed nodes and synchronizes their data with the cluster.
- **Web Dashboard:** Provides an interactive interface to manage keys, monitor logs, and control nodes.
- **REST API:** Supports operations such as setting, retrieving, and deleting key-value pairs.

## 🏗️ System Architecture

The system consists of one gateway and three distributed nodes.

| Component | Port | Responsibility |
|---|---|---|
| Gateway | 9090 (or `PORT`) | Web dashboard and REST API |
| Node 1 | 8081 | Raft consensus and gossip |
| Node 2 | 8082 | Raft consensus and gossip |
| Node 3 | 8083 | Raft consensus and gossip |

### How It Works

1. **Cluster Initialization:** The gateway starts and manages all three nodes.
2. **Leader Election:** Raft automatically elects one node as the cluster leader.
3. **Write Operations:** Client write requests are forwarded to the current leader.
4. **Log Replication:** The leader replicates operations to follower nodes.
5. **Commitment:** A write is committed after receiving confirmation from a majority of nodes (at least 2 out of 3).
6. **Failure Detection:** The Gossip Protocol continuously monitors node availability.
7. **Leader Recovery:** If the leader fails, the remaining nodes elect a new leader.
8. **Node Recovery:** When a stopped node restarts, it restores its persisted state and synchronizes with the cluster.

## 🛠️ Technologies Used

- **Programming Language:** Go (Golang)
- **Consensus Algorithm:** Raft
- **Membership Protocol:** Gossip Protocol
- **Storage:** In-memory key-value storage with disk persistence
- **Communication:** HTTP / REST API
- **Frontend:** Web-based dashboard

## ⚙️ Installation and Execution

### Prerequisites

- Go 1.22 or later
- Git
- A terminal or command prompt

### Windows (PowerShell)

```powershell
# Build the application
go build -o node.exe .

# Configure the gateway port
$env:PORT="9090"

# Start the gateway and cluster
go run ./gateway
```

### Linux/macOS

```bash
# Build the application
go build -o node .

# Configure the gateway port and start the cluster
PORT=9090 go run ./gateway
```

### Access the Dashboard

Once the gateway starts, open the following URL in your browser:

**http://localhost:9090**

The gateway automatically manages the three nodes. Do not start the nodes separately while the gateway is running.

Press `Ctrl + C` in the terminal to stop the application.

## 🧪 Testing the Cluster

Follow these steps to explore the distributed system:

1. Start the application and open the web dashboard.
2. Save a key-value pair using the dashboard.
3. Identify the current Raft leader.
4. Stop the leader using the node management controls.
5. Observe how the remaining nodes elect a new leader.
6. Save another key-value pair through the dashboard.
7. Restart the previously stopped node.
8. Observe how the restarted node synchronizes with the cluster.
9. Stop two nodes and attempt another write operation.
10. Verify that new writes cannot be committed without a majority.

## 🔌 REST API Endpoints

The gateway exposes the following API endpoints:

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/cluster` | Returns cluster status, membership, and node logs |
| POST | `/api/set` | Stores a key-value pair |
| POST | `/api/delete` | Deletes a key |
| POST | `/api/node` | Starts or stops a node |

### Example API Requests

**Save a key**

```json
{
  "key": "name",
  "value": "Distributed System"
}
```

**Delete a key**

```json
{
  "key": "name"
}
```

**Stop a node**

```json
{
  "id": "node1",
  "action": "stop"
}
```

**Start a node**

```json
{
  "id": "node1",
  "action": "start"
}
```

### Node-Level API

Each node also exposes the following endpoints on its respective port:

| Endpoint | Purpose |
|---|---|
| `/status` | Returns node status |
| `/get` | Retrieves data from the local node |
| `/set` | Performs a local or supported write operation |
| `/delete` | Deletes a key |
| `/members` | Displays cluster membership |

**Note:** The `/get` endpoint reads from the individual node's local copy. Its data may temporarily lag behind the latest committed cluster state.

## 📁 Project Structure

```text
Hybrid-Distributed-Key-Value-Store/
│
├── main.go              # Starts an individual node
│
├── gateway/             # Gateway and web dashboard
│
├── raft/                # Raft consensus implementation
│   ├── election
│   ├── replication
│   └── gossip
│
├── data/                # Persistent node data
│
└── README.md             # Project documentation
```

*The directory structure above is illustrative; adjust it to match the actual repository.*

## 🎯 Project Objectives

- Understand distributed systems and decentralized communication.
- Implement leader election and consensus using Raft.
- Explore failure detection using the Gossip Protocol.
- Maintain data consistency through log replication.
- Demonstrate fault tolerance and node recovery.
- Develop a web interface for monitoring and managing distributed nodes.

## 📌 Conclusion

This project demonstrates how distributed systems maintain data consistency, coordinate multiple nodes, and handle failures using consensus and membership protocols.

By combining **Raft for consensus** and **Gossip for failure detection**, the system provides a practical demonstration of leader election, replicated storage, fault tolerance, and distributed data management.

---

**Developed using Go | Raft Consensus | Gossip Protocol | Distributed Systems**
