package main

import (
	"fmt"
	"sort"
)

// State is what a node believes about another node. The order matters: a later
// state is a stronger claim, so at the same incarnation a suspicion beats an
// alive claim and a death beats a suspicion.
type State int

const (
	Alive State = iota
	Suspect
	Dead
)

func (s State) String() string {
	switch s {
	case Alive:
		return "alive"
	case Suspect:
		return "suspect"
	case Dead:
		return "dead"
	}
	return "unknown"
}

// Update is the unit that gossip carries: one node's claim about another node,
// versioned by incarnation. Incarnation numbers are how a node refutes a rumour
// about itself: it increments its own incarnation and the higher number wins
// everywhere.
type Update struct {
	About       string `json:"about"`
	State       State  `json:"state"`
	Incarnation uint64 `json:"incarnation"`
	// Source is who told us, for the log. It is not part of the version.
	Source string `json:"source,omitempty"`
}

func (u Update) key() string {
	return fmt.Sprintf("%s/%d/%d", u.About, u.Incarnation, u.State)
}

// newerThan reports whether u should replace v: a higher incarnation always
// wins, and at the same incarnation a stronger state wins.
func (u Update) newerThan(v Update) bool {
	if u.Incarnation != v.Incarnation {
		return u.Incarnation > v.Incarnation
	}
	return u.State > v.State
}

// Member is one entry in a node's membership table.
type Member struct {
	Addr        string `json:"addr"`
	State       State  `json:"state"`
	Incarnation uint64 `json:"incarnation"`
	// SuspectAt is the tick the suspicion started, used by the suspicion timer.
	SuspectAt int64 `json:"suspect_at"`
}

// Table is a node's view of the cluster.
type Table struct {
	members map[string]*Member
}

func NewTable() *Table {
	return &Table{members: map[string]*Member{}}
}

// Apply folds an update into the table and reports whether anything changed.
// This is the whole convergence rule: every node applies the same comparison,
// so every node that has seen the same updates holds the same table.
func (t *Table) Apply(u Update, now int64) bool {
	existing, ok := t.members[u.About]
	if !ok {
		t.members[u.About] = &Member{Addr: u.About, State: u.State, Incarnation: u.Incarnation, SuspectAt: now}
		return true
	}
	current := Update{About: existing.Addr, State: existing.State, Incarnation: existing.Incarnation}
	if !u.newerThan(current) {
		return false
	}
	existing.State = u.State
	existing.Incarnation = u.Incarnation
	if u.State == Suspect {
		existing.SuspectAt = now
	} else {
		existing.SuspectAt = 0
	}
	return true
}

func (t *Table) Get(addr string) (Member, bool) {
	m, ok := t.members[addr]
	if !ok {
		return Member{}, false
	}
	return *m, true
}

// Alive returns every address the node currently believes is alive, sorted so
// that a simulation is reproducible.
func (t *Table) Alive() []string {
	var out []string
	for addr, m := range t.members {
		if m.State == Alive {
			out = append(out, addr)
		}
	}
	sort.Strings(out)
	return out
}

func (t *Table) Dead() []string {
	var out []string
	for addr, m := range t.members {
		if m.State == Dead {
			out = append(out, addr)
		}
	}
	sort.Strings(out)
	return out
}

func (t *Table) Len() int { return len(t.members) }

// Snapshot returns every member, sorted by address.
func (t *Table) Snapshot() []Member {
	out := make([]Member, 0, len(t.members))
	for _, m := range t.members {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Addr < out[j].Addr })
	return out
}

// StateFingerprint is the table without incarnation numbers: the view of who is
// alive, suspect or dead. Two nodes that agree here agree on the cluster.
func (t *Table) StateFingerprint() string {
	s := ""
	for _, m := range t.Snapshot() {
		s += fmt.Sprintf("%s=%s;", m.Addr, m.State)
	}
	return s
}

// Fingerprint is a stable string of the table, used to compare two nodes' views.
func (t *Table) Fingerprint() string {
	s := ""
	for _, m := range t.Snapshot() {
		s += fmt.Sprintf("%s=%s@%d;", m.Addr, m.State, m.Incarnation)
	}
	return s
}
