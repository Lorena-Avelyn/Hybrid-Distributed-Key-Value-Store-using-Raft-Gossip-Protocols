package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"mini_project/store"
)

type NodeState string

const (
	Follower  NodeState = "Follower"
	Candidate NodeState = "Candidate"
	Leader    NodeState = "Leader"
)

type RaftNode struct {
	mu sync.Mutex

	ID          string
	CurrentTerm int
	VotedFor    string
	State       NodeState

	Peers       []Peer
	Log         []LogEntry
	CommitIndex int
	LastApplied int
	NextIndex   map[string]int
	MatchIndex  map[string]int

	Store *store.Store

	electionReset chan struct{}
	client        *http.Client
	storagePath   string
	Membership    map[string]GossipMember
}

type persistedState struct {
	CurrentTerm int        `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
	CommitIndex int        `json:"commitIndex"`
}

func NewRaftNode(id string) *RaftNode {
	n := &RaftNode{
		ID:            id,
		State:         Follower,
		Log:           make([]LogEntry, 0),
		CommitIndex:   -1,
		LastApplied:   -1,
		NextIndex:     make(map[string]int),
		MatchIndex:    make(map[string]int),
		Store:         store.NewStore(),
		electionReset: make(chan struct{}, 1),
		client:        &http.Client{Timeout: 700 * time.Millisecond},
		storagePath:   filepath.Join("data", "raft_"+id+".json"),
		Membership:    make(map[string]GossipMember),
	}
	n.Membership[n.ID] = GossipMember{
		ID:          n.ID,
		Status:      MemberAlive,
		Incarnation: 1,
		LastSeen:    time.Now(),
	}
	if err := n.loadState(); err != nil {
		fmt.Println("Could not load persisted Raft state:", err)
	}
	if err := n.initializeGossipIncarnation(); err != nil {
		fmt.Println("Could not initialize Gossip incarnation:", err)
	}
	n.applyCommittedLocked()
	return n
}

func (n *RaftNode) AddPeer(id, address string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Peers = append(n.Peers, Peer{ID: id, Address: address})

	n.Membership[id] = GossipMember{
		ID:          id,
		Address:     address,
		Status:      MemberAlive,
		Incarnation: 1,
		LastSeen:    time.Now(),
	}
}

func (n *RaftNode) StateSnapshot() (NodeState, int, string, int, int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.State, n.CurrentTerm, n.VotedFor, n.CommitIndex, len(n.Log) - 1
}

func (n *RaftNode) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.State == Leader
}

func (n *RaftNode) signalElectionReset() {
	select {
	case n.electionReset <- struct{}{}:
	default:
	}
}

func (n *RaftNode) resetElectionTimer() time.Duration {
	return time.Duration(350+rand.Intn(250)) * time.Millisecond
}

// StartElectionTimer runs the follower/candidate election loop.
func (n *RaftNode) StartElectionTimer() {
	timer := time.NewTimer(n.resetElectionTimer())
	defer timer.Stop()

	for {
		select {
		case <-n.electionReset:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(n.resetElectionTimer())
		case <-timer.C:
			n.startElection()
			timer.Reset(n.resetElectionTimer())
		}
	}
}

func (n *RaftNode) startElection() {
	n.mu.Lock()
	if n.State == Leader {
		n.mu.Unlock()
		return
	}
	n.State = Candidate
	n.CurrentTerm++
	term := n.CurrentTerm
	n.VotedFor = n.ID
	lastIndex := len(n.Log) - 1
	lastTerm := 0
	if lastIndex >= 0 {
		lastTerm = n.Log[lastIndex].Term
	}
	peers := append([]Peer(nil), n.Peers...)
	if err := n.persistLocked(); err != nil {
		fmt.Println("Persist election state:", err)
	}
	n.mu.Unlock()

	fmt.Printf("Node %s started election for term %d\n", n.ID, term)
	votes := 1
	type voteResult struct {
		granted bool
		term    int
	}
	results := make(chan voteResult, len(peers))
	request := VoteRequest{Term: term, CandidateID: n.ID, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
	for _, peer := range peers {
		go func(p Peer) {
			var response VoteResponse
			if postJSON(n.client, p.Address+"/requestVote", request, &response) != nil {
				results <- voteResult{}
				return
			}
			results <- voteResult{granted: response.VoteGranted, term: response.Term}
		}(peer)
	}

	for range peers {
		result := <-results
		if result.term > term {
			n.stepDown(result.term)
			return
		}
		if result.granted {
			votes++
		}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.State != Candidate || n.CurrentTerm != term {
		return
	}
	if votes > (len(peers)+1)/2 {
		n.State = Leader
		for _, peer := range peers {
			n.NextIndex[peer.ID] = len(n.Log)
			n.MatchIndex[peer.ID] = -1
		}
		fmt.Printf("Node %s became LEADER for term %d (%d/%d votes)\n", n.ID, term, votes, len(peers)+1)
		go n.StartHeartbeat()
	} else {
		n.State = Follower
		fmt.Printf("Node %s lost election for term %d (%d/%d votes)\n", n.ID, term, votes, len(peers)+1)
	}
}

func (n *RaftNode) stepDown(term int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if term > n.CurrentTerm {
		n.CurrentTerm = term
		n.VotedFor = ""
		n.State = Follower
		if err := n.persistLocked(); err != nil {
			fmt.Println("Persist term:", err)
		}
		n.signalElectionReset()
	}
}

func (n *RaftNode) handleVoteRequest(request VoteRequest) VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := VoteResponse{Term: n.CurrentTerm}
	if request.Term < n.CurrentTerm {
		return response
	}
	if request.Term > n.CurrentTerm {
		n.CurrentTerm = request.Term
		n.VotedFor = ""
		n.State = Follower
	}

	lastIndex := len(n.Log) - 1
	lastTerm := 0
	if lastIndex >= 0 {
		lastTerm = n.Log[lastIndex].Term
	}
	candidateLogIsUpToDate := request.LastLogTerm > lastTerm ||
		(request.LastLogTerm == lastTerm && request.LastLogIndex >= lastIndex)

	if (n.VotedFor == "" || n.VotedFor == request.CandidateID) && candidateLogIsUpToDate {
		n.VotedFor = request.CandidateID
		response.VoteGranted = true
		n.signalElectionReset()
	}
	response.Term = n.CurrentTerm
	if err := n.persistLocked(); err != nil {
		fmt.Println("Persist vote:", err)
	}
	return response
}

func (n *RaftNode) handleAppendEntries(request AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := AppendEntriesResponse{Term: n.CurrentTerm, Success: false, ConflictIndex: len(n.Log)}
	if request.Term < n.CurrentTerm {
		return response
	}
	if request.Term > n.CurrentTerm {
		n.CurrentTerm = request.Term
		n.VotedFor = ""
	}
	n.State = Follower
	n.signalElectionReset()

	if request.PrevLogIndex < -1 {
		response.Term = n.CurrentTerm
		return response
	}
	if request.PrevLogIndex >= 0 {
		if request.PrevLogIndex >= len(n.Log) {
			response.ConflictIndex = len(n.Log)
			response.Term = n.CurrentTerm
			return response
		}
		if n.Log[request.PrevLogIndex].Term != request.PrevLogTerm {
			conflictTerm := n.Log[request.PrevLogIndex].Term
			index := request.PrevLogIndex
			for index > 0 && n.Log[index-1].Term == conflictTerm {
				index--
			}
			response.ConflictIndex = index
			response.Term = n.CurrentTerm
			return response
		}
	}

	logChanged := false
	for i, entry := range request.Entries {
		index := request.PrevLogIndex + 1 + i
		if index < len(n.Log) {
			if n.Log[index].Term != entry.Term {
				n.Log = append(n.Log[:index], request.Entries[i:]...)
				logChanged = true
				break
			}
		} else {
			n.Log = append(n.Log, request.Entries[i:]...)
			logChanged = true
			break
		}
	}

	if request.LeaderCommit > n.CommitIndex {
		lastIndex := len(n.Log) - 1
		if request.LeaderCommit < lastIndex {
			n.CommitIndex = request.LeaderCommit
		} else {
			n.CommitIndex = lastIndex
		}
		n.applyCommittedLocked()
		logChanged = true
	}
	if logChanged || request.Term > response.Term {
		if err := n.persistLocked(); err != nil {
			fmt.Println("Persist follower log:", err)
		}
	}

	response.Term = n.CurrentTerm
	response.Success = true
	response.ConflictIndex = 0
	return response
}

func (n *RaftNode) applyEntryLocked(entry LogEntry) {
	command := entry.Command
	if command == "" { // Compatibility with the earlier SET-only log format.
		command = "SET"
	}
	switch command {
	case "SET":
		n.Store.Set(entry.Key, entry.Value)
	case "DELETE":
		n.Store.Delete(entry.Key)
	}
}

func (n *RaftNode) applyCommittedLocked() {
	for n.LastApplied < n.CommitIndex {
		n.LastApplied++
		if n.LastApplied >= 0 && n.LastApplied < len(n.Log) {
			n.applyEntryLocked(n.Log[n.LastApplied])
		}
	}
}

func (n *RaftNode) persistLocked() error {
	state := persistedState{CurrentTerm: n.CurrentTerm, VotedFor: n.VotedFor, Log: n.Log, CommitIndex: n.CommitIndex}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(n.storagePath), 0755); err != nil {
		return err
	}
	tmp := n.storagePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, n.storagePath)
}

func (n *RaftNode) loadState() error {
	data, err := os.ReadFile(n.storagePath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var state persistedState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	n.CurrentTerm = state.CurrentTerm
	n.VotedFor = state.VotedFor
	n.Log = state.Log
	if n.Log == nil {
		n.Log = make([]LogEntry, 0)
	}
	n.CommitIndex = state.CommitIndex
	if n.CommitIndex >= len(n.Log) {
		n.CommitIndex = len(n.Log) - 1
	}
	return nil
}

func postJSON(client *http.Client, url string, request any, response any) error {
	data, err := json.Marshal(request)
	if err != nil {
		return err
	}
	httpResponse, err := client.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer httpResponse.Body.Close()
	if httpResponse.StatusCode < 200 || httpResponse.StatusCode >= 300 {
		return fmt.Errorf("RPC returned HTTP %s", httpResponse.Status)
	}
	return json.NewDecoder(httpResponse.Body).Decode(response)
}

// HandleVoteRequest and HandleAppendEntries expose the RPC handlers to the HTTP server.
func (n *RaftNode) HandleVoteRequest(request VoteRequest) VoteResponse {
	return n.handleVoteRequest(request)
}

func (n *RaftNode) HandleAppendEntries(request AppendEntriesRequest) AppendEntriesResponse {
	return n.handleAppendEntries(request)
}
func (n *RaftNode) SetAddress(address string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	member := n.Membership[n.ID]
	member.ID = n.ID
	member.Address = address
	member.Status = MemberAlive
	member.LastSeen = time.Now()

	n.Membership[n.ID] = member
}
