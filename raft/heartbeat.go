package raft

import (
	"fmt"
	"sync"
	"time"
)

// StartHeartbeat is the leader replication loop. AppendEntries with an empty
// Entries slice is a heartbeat; the same RPC also carries pending log entries.
func (n *RaftNode) StartHeartbeat() {
	n.mu.Lock()
	term := n.CurrentTerm
	n.mu.Unlock()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		n.mu.Lock()
		stillLeader := n.State == Leader && n.CurrentTerm == term
		n.mu.Unlock()
		if !stillLeader {
			return
		}

		n.replicateAll()
		<-ticker.C
	}
}

func (n *RaftNode) replicateAll() {
	n.mu.Lock()
	if n.State != Leader {
		n.mu.Unlock()
		return
	}
	peers := append([]Peer(nil), n.Peers...)
	n.mu.Unlock()

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func(p Peer) {
			defer wg.Done()
			n.replicatePeer(p)
		}(peer)
	}
	wg.Wait()

	if n.advanceCommitIndex() {
		// Send the newly advanced LeaderCommit to followers promptly.
		var second sync.WaitGroup
		for _, peer := range peers {
			second.Add(1)
			go func(p Peer) {
				defer second.Done()
				n.replicatePeer(p)
			}(peer)
		}
		second.Wait()
	}
}

func (n *RaftNode) replicatePeer(peer Peer) {
	for attempts := 0; attempts < 20; attempts++ {
		n.mu.Lock()
		if n.State != Leader {
			n.mu.Unlock()
			return
		}
		term := n.CurrentTerm
		next := n.NextIndex[peer.ID]
		if next < 0 {
			next = 0
		}
		if next > len(n.Log) {
			next = len(n.Log)
		}
		prevIndex := next - 1
		prevTerm := 0
		if prevIndex >= 0 {
			prevTerm = n.Log[prevIndex].Term
		}
		entries := append([]LogEntry(nil), n.Log[next:]...)
		leaderCommit := n.CommitIndex
		n.mu.Unlock()

		request := AppendEntriesRequest{
			Term: term, LeaderID: n.ID,
			PrevLogIndex: prevIndex, PrevLogTerm: prevTerm,
			Entries: entries, LeaderCommit: leaderCommit,
		}
		var response AppendEntriesResponse
		if err := postJSON(n.client, peer.Address+"/appendEntries", request, &response); err != nil {
			return // Peer may be offline; retry on the next heartbeat tick.
		}
		if response.Term > term {
			n.stepDown(response.Term)
			return
		}

		n.mu.Lock()
		if n.State != Leader || n.CurrentTerm != term {
			n.mu.Unlock()
			return
		}
		if response.Success {
			matched := prevIndex + len(entries)
			if matched > n.MatchIndex[peer.ID] {
				n.MatchIndex[peer.ID] = matched
			}
			n.NextIndex[peer.ID] = n.MatchIndex[peer.ID] + 1
			n.mu.Unlock()
			return
		}

		newNext := response.ConflictIndex
		if newNext <= 0 || newNext >= next {
			newNext = next - 1
		}
		if newNext < 0 {
			newNext = 0
		}
		n.NextIndex[peer.ID] = newNext
		n.mu.Unlock()
	}
	fmt.Printf("Could not synchronize follower %s after retries\n", peer.ID)
}
