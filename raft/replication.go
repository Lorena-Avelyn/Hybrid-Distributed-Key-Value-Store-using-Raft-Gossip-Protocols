package raft

import "fmt"

// Propose appends a command and waits for it to be committed by a majority.
// A failed proposal remains in the leader's log and may commit on a later retry.
func (n *RaftNode) Propose(command, key, value string) error {
	n.mu.Lock()
	if n.State != Leader {
		n.mu.Unlock()
		return fmt.Errorf("this node is not the leader")
	}
	entry := LogEntry{Term: n.CurrentTerm, Command: command, Key: key, Value: value}
	n.Log = append(n.Log, entry)
	index := len(n.Log) - 1
	if err := n.persistLocked(); err != nil {
		n.Log = n.Log[:index]
		n.mu.Unlock()
		return fmt.Errorf("could not persist log entry: %w", err)
	}
	n.mu.Unlock()

	n.replicateAll()

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.State != Leader {
		return fmt.Errorf("leadership changed before the entry was committed")
	}
	if n.CommitIndex < index {
		return fmt.Errorf("entry was not committed: majority of nodes did not acknowledge it")
	}
	return nil
}

// advanceCommitIndex applies the Raft current-term majority commit rule.
func (n *RaftNode) advanceCommitIndex() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.State != Leader {
		return false
	}

	oldCommit := n.CommitIndex
	lastIndex := len(n.Log) - 1
	for index := lastIndex; index > n.CommitIndex; index-- {
		if n.Log[index].Term != n.CurrentTerm {
			continue
		}
		replicated := 1 // The leader itself has this entry.
		for _, peer := range n.Peers {
			if n.MatchIndex[peer.ID] >= index {
				replicated++
			}
		}
		if replicated > (len(n.Peers)+1)/2 {
			n.CommitIndex = index
			n.applyCommittedLocked()
			if err := n.persistLocked(); err != nil {
				fmt.Println("Persist commit index:", err)
			}
			break
		}
	}
	return n.CommitIndex > oldCommit
}

// ReplicateLog is retained for compatibility with earlier project code.
// New client requests should use Propose so commitment can be checked.
func (n *RaftNode) ReplicateLog(entry LogEntry) {
	_ = n.Propose(entry.Command, entry.Key, entry.Value)
}
