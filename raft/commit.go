package raft

// ApplyCommittedEntries applies all entries through CommitIndex.
// Internal Raft paths call applyCommittedLocked while holding the node mutex.
func (n *RaftNode) ApplyCommittedEntries() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.applyCommittedLocked()
}
