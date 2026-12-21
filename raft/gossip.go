package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type MemberStatus string

const (
	MemberAlive   MemberStatus = "Alive"
	MemberSuspect MemberStatus = "Suspect"
	MemberDead    MemberStatus = "Dead"
)

type GossipMember struct {
	ID          string       `json:"id"`
	Address     string       `json:"address"`
	Status      MemberStatus `json:"status"`
	Incarnation uint64       `json:"incarnation"`
	LastSeen    time.Time    `json:"lastSeen"`
}

type GossipMessage struct {
	SenderID string         `json:"senderId"`
	Members  []GossipMember `json:"members"`
}

func (n *RaftNode) MergeGossipMessage(message GossipMessage) {
	n.mu.Lock()
	defer n.mu.Unlock()

	for _, member := range message.Members {
		if member.ID == "" || member.ID == n.ID {
			continue
		}

		existing, exists := n.Membership[member.ID]

		if !exists || member.Incarnation > existing.Incarnation {
			if member.Address == "" && exists {
				member.Address = existing.Address
			}

			n.Membership[member.ID] = member
			continue
		}

		if member.Incarnation < existing.Incarnation {
			continue
		}

		if member.Address != "" {
			existing.Address = member.Address
		}

		if member.Status == MemberDead {
			existing.Status = MemberDead
		} else if member.Status == MemberAlive && existing.Status != MemberDead {
			existing.Status = MemberAlive
		} else if member.Status == MemberSuspect && existing.Status == MemberAlive {
			existing.Status = MemberSuspect
		}

		n.Membership[member.ID] = existing
	}

	if message.SenderID != "" && message.SenderID != n.ID {
		sender, exists := n.Membership[message.SenderID]

		if exists {
			sender.Status = MemberAlive
			sender.LastSeen = time.Now()
			n.Membership[message.SenderID] = sender
		}
	}
}

func (n *RaftNode) GetGossipMessage() GossipMessage {
	n.mu.Lock()
	defer n.mu.Unlock()

	members := make([]GossipMember, 0, len(n.Membership))

	for _, member := range n.Membership {
		members = append(members, member)
	}

	return GossipMessage{
		SenderID: n.ID,
		Members:  members,
	}
}

func (n *RaftNode) sendGossip() {
	n.mu.Lock()
	peers := make([]Peer, len(n.Peers))
	copy(peers, n.Peers)
	n.mu.Unlock()

	message := n.GetGossipMessage()

	data, err := json.Marshal(message)
	if err != nil {
		return
	}

	for _, peer := range peers {
		url := strings.TrimRight(peer.Address, "/") + "/gossip"

		resp, err := n.client.Post(
			url,
			"application/json",
			bytes.NewBuffer(data),
		)

		if err != nil {
			continue
		}

		resp.Body.Close()

		n.mu.Lock()
		member, exists := n.Membership[peer.ID]

		if exists {
			member.Status = MemberAlive
			member.LastSeen = time.Now()
			n.Membership[peer.ID] = member
		}
		n.mu.Unlock()
	}
}

func (n *RaftNode) StartGossip(interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			n.sendGossip()
			<-ticker.C
		}
	}()
}

func (n *RaftNode) CheckFailures() {
	n.mu.Lock()
	defer n.mu.Unlock()

	now := time.Now()

	for id, member := range n.Membership {
		if id == n.ID || member.Status == MemberDead {
			continue
		}

		elapsed := now.Sub(member.LastSeen)

		if elapsed > 10*time.Second {
			member.Status = MemberDead
		} else if elapsed > 5*time.Second {
			member.Status = MemberSuspect
		}

		n.Membership[id] = member
	}
}

func (n *RaftNode) StartFailureDetector() {
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			n.CheckFailures()
		}
	}()
}

func (n *RaftNode) initializeGossipIncarnation() error {
	if err := os.MkdirAll("data", 0755); err != nil {
		return err
	}

	path := filepath.Join("data", "gossip_"+n.ID+".inc")

	var incarnation uint64

	data, err := os.ReadFile(path)

	if err == nil {
		incarnation, err = strconv.ParseUint(string(data), 10, 64)
		if err != nil {
			return fmt.Errorf("invalid incarnation file: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	incarnation++

	if err := os.WriteFile(
		path,
		[]byte(strconv.FormatUint(incarnation, 10)),
		0644,
	); err != nil {
		return err
	}

	n.mu.Lock()
	member := n.Membership[n.ID]
	member.ID = n.ID
	member.Incarnation = incarnation
	member.Status = MemberAlive
	member.LastSeen = time.Now()
	n.Membership[n.ID] = member
	n.mu.Unlock()

	return nil
}
