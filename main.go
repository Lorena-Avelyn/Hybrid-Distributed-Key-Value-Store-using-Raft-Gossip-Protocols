package main

import (
	"fmt"
	"os"
	"time"

	"mini_project/raft"
	"mini_project/server"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Println("Usage: go run main.go <Node1|Node2|Node3> <port>")
		os.Exit(1)
	}

	nodeID := os.Args[1]
	port := os.Args[2]
	node := raft.NewRaftNode(nodeID)
	node.SetAddress("http://localhost:" + port)

	switch nodeID {
	case "Node1":
		node.AddPeer("Node2", "http://localhost:8082")
		node.AddPeer("Node3", "http://localhost:8083")
	case "Node2":
		node.AddPeer("Node1", "http://localhost:8081")
		node.AddPeer("Node3", "http://localhost:8083")
	case "Node3":
		node.AddPeer("Node1", "http://localhost:8081")
		node.AddPeer("Node2", "http://localhost:8082")
	default:
		fmt.Printf("Unknown node ID %q. Use Node1, Node2, or Node3.\n", nodeID)
		os.Exit(1)
	}

	go node.StartElectionTimer()
	node.StartGossip(2 * time.Second)
	node.StartFailureDetector()
	server.StartServer(node, port)
}
