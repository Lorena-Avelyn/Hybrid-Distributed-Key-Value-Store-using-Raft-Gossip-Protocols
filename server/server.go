package server

import (
	"encoding/json"
	"fmt"
	"net/http"

	"mini_project/raft"
)

type Server struct {
	Node *raft.RaftNode
}

func (s *Server) homeHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "Raft Node is Running!")
}

func (s *Server) setHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	key := r.URL.Query().Get("key")
	value := r.URL.Query().Get("value")
	if key == "" {
		http.Error(w, "Key cannot be empty", http.StatusBadRequest)
		return
	}
	if err := s.Node.Propose("SET", key, value); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	fmt.Fprintln(w, "Stored successfully and committed by a majority!")
}

func (s *Server) getHandler(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Key is required", http.StatusBadRequest)
		return
	}
	value, exists := s.Node.Store.Get(key)
	if !exists {
		http.Error(w, "Key not found", http.StatusNotFound)
		return
	}
	fmt.Fprintln(w, value)
}

func (s *Server) deleteHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Key is required", http.StatusBadRequest)
		return
	}
	if err := s.Node.Propose("DELETE", key, ""); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	fmt.Fprintln(w, "Key deleted and operation committed by a majority!")
}

func (s *Server) statusHandler(w http.ResponseWriter, r *http.Request) {
	state, term, votedFor, commitIndex, lastIndex := s.Node.StateSnapshot()
	fmt.Fprintf(w, "Node ID      : %s\n", s.Node.ID)
	fmt.Fprintf(w, "State        : %s\n", state)
	fmt.Fprintf(w, "Current Term : %d\n", term)
	fmt.Fprintf(w, "Voted For    : %s\n", votedFor)
	fmt.Fprintf(w, "Commit Index : %d\n", commitIndex)
	fmt.Fprintf(w, "Last Log Index: %d\n", lastIndex)
}

func (s *Server) requestVoteHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var request raft.VoteRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid request", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(s.Node.HandleVoteRequest(request)); err != nil {
		fmt.Println("Could not write vote response:", err)
	}
}

func (s *Server) appendEntriesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var request raft.AppendEntriesRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid request", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(s.Node.HandleAppendEntries(request)); err != nil {
		fmt.Println("Could not write AppendEntries response:", err)
	}
}

func StartServer(node *raft.RaftNode, port string) {
	s := &Server{Node: node}
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.homeHandler)
	mux.HandleFunc("/set", s.setHandler)
	mux.HandleFunc("/get", s.getHandler)
	mux.HandleFunc("/delete", s.deleteHandler)
	mux.HandleFunc("/status", s.statusHandler)
	mux.HandleFunc("/requestVote", s.requestVoteHandler)
	mux.HandleFunc("/appendEntries", s.appendEntriesHandler)
	mux.HandleFunc("/gossip", s.gossipHandler)
	mux.HandleFunc("/members", s.membersHandler)
	address := ":" + port
	fmt.Println("Server started on http://localhost" + address)
	if err := http.ListenAndServe(address, mux); err != nil {
		fmt.Println("HTTP server stopped:", err)
	}
}

func (s *Server) gossipHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var message raft.GossipMessage

	if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
		http.Error(w, "Invalid gossip message", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	s.Node.MergeGossipMessage(message)

	w.WriteHeader(http.StatusOK)
	fmt.Fprintln(w, "Gossip message received")
}

func (s *Server) membersHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	members := s.Node.GetGossipMessage().Members

	if err := json.NewEncoder(w).Encode(members); err != nil {
		http.Error(w, "Could not encode members", http.StatusInternalServerError)
	}
}
