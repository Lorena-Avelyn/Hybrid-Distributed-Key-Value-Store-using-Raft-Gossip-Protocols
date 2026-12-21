package raft

// LogEntry is one replicated state-machine command.
type LogEntry struct {
	Term    int    `json:"term"`
	Command string `json:"command"` // SET or DELETE
	Key     string `json:"key"`
	Value   string `json:"value,omitempty"`
}
