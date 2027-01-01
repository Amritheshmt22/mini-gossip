package main

import (
	"fmt"
	"math/rand"
	"sort"
)

// A Node is one member of the cluster running the SWIM protocol. Everything it
// does is driven by Tick, which makes a whole cluster a deterministic
// simulation: same seed, same events, same result, every time.
//
// One round of the protocol:
//
//  1. pick a random member and ping it, piggybacking the newest gossip
//  2. if it does not answer in time, ask k other members to ping it for us
//     (an indirect probe, so one bad link does not get a healthy node killed)
//  3. if nobody gets an answer, mark it suspect and start a timer
//  4. if the timer runs out with no refutation, mark it dead
//  5. a node that hears a rumour about itself refutes it by raising its own
//     incarnation, and the higher number wins everywhere
type Node struct {
	Addr string

	Table       *Table
	Incarnation uint64

	// Timing, in ticks.
	ProtocolPeriod int64
	PingTimeout    int64
	SuspicionTicks int64
	IndirectFanout int
	GossipFanout   int

	rng     *rand.Rand
	seq     uint64
	nextAt  int64
	probes  map[uint64]*probe
	pending []Update // gossip waiting to be sent on
	seen    map[string]bool
	log     []string

	// Down makes the node stop answering, which is how a crash is simulated.
	Down bool
}

type probe struct {
	target   string
	deadline int64
	indirect bool
}

func NewNode(addr string, seed int64) *Node {
	return &Node{
		Addr:           addr,
		rng:            rand.New(rand.NewSource(seed)),
		Table:          NewTable(),
		ProtocolPeriod: 4,
		PingTimeout:    2,
		SuspicionTicks: 8,
		IndirectFanout: 2,
		GossipFanout:   3,
		probes:         map[uint64]*probe{},
		seen:           map[string]bool{},
	}
}

// Join adds another node to this node's table as alive.
func (n *Node) Join(addr string) {
	if addr == n.Addr {
		return
	}
	n.Table.Apply(Update{About: addr, State: Alive, Incarnation: 0}, 0)
}

// queue adds an update to the gossip this node will spread, once.
func (n *Node) queue(u Update) {
	key := u.key()
	if n.seen[key] {
		return
	}
	n.seen[key] = true
	n.pending = append(n.pending, u)
}

func (n *Node) takeGossip(limit int) []Update {
	if limit <= 0 || len(n.pending) == 0 {
		return nil
	}
	if limit > len(n.pending) {
		limit = len(n.pending)
	}
	out := n.pending[:limit]
	n.pending = append([]Update(nil), n.pending[limit:]...)
	return out
}

// Receive handles one message and returns any replies to send.
func (n *Node) Receive(m Message, now int64) []Message {
	if n.Down {
		return nil
	}
	// Hearing from a node is itself evidence that it is up. Without this rule a
	// node that was wrongly declared dead has no way back except a refutation
	// that may never reach anyone, and a partition that heals stays healed in
	// name only.
	if m.From != n.Addr {
		n.markAlive(m.From, now, "heard from")
	}
	// Every message carries gossip; fold it in first.
	n.applyAll(m.Updates, now, m.From)

	var replies []Message
	switch m.Kind {
	case "ping":
		replies = append(replies, Message{From: n.Addr, To: m.From, Kind: "ack", Seq: m.Seq})
	case "pingreq":
		// A third party asked us to probe someone on its behalf.
		replies = append(replies, Message{From: n.Addr, To: m.Target, Kind: "pingreq-ping", Seq: m.Seq, Relay: m.From})
	case "pingreq-ping":
		replies = append(replies, Message{From: n.Addr, To: m.Relay, Kind: "pingreq-ack", Seq: m.Seq, Target: n.Addr})
	case "ack":
		// The sequence number is only unique per sender, so an ack has to come
		// from the node that was probed. Without this check one node's ack can
		// cancel a probe of a different node that happens to share the number.
		if p, ok := n.probes[m.Seq]; ok && p.target == m.From {
			delete(n.probes, m.Seq)
			n.markAlive(p.target, now, "ack")
		}
	case "pingreq-ack":
		if p, ok := n.probes[m.Seq]; ok && p.target == m.Target {
			delete(n.probes, m.Seq)
			n.markAlive(p.target, now, "indirect ack")
		}
	}
	return replies
}

// applyAll folds a batch of updates in and queues the ones that changed
// something, which is what keeps a rumour moving after the first hop.
func (n *Node) applyAll(updates []Update, now int64, from string) {
	for _, u := range updates {
		if u.About == n.Addr {
			// A rumour about me. If it says I am suspect or dead, refute it.
			if u.State != Alive && u.Incarnation >= n.Incarnation {
				n.Incarnation = u.Incarnation + 1
				refute := Update{About: n.Addr, State: Alive, Incarnation: n.Incarnation}
				n.Table.Apply(refute, now)
				n.queue(refute)
				n.logf(now, "refuted %s about myself with incarnation %d", u.State, n.Incarnation)
			}
			continue
		}
		if n.Table.Apply(u, now) {
			n.queue(Update{About: u.About, State: u.State, Incarnation: u.Incarnation})
			n.logf(now, "learned %s is %s at incarnation %d (from %s)", u.About, u.State, u.Incarnation, from)
		}
	}
}

func (n *Node) markAlive(addr string, now int64, why string) {
	m, ok := n.Table.Get(addr)
	if !ok {
		n.Table.Apply(Update{About: addr, State: Alive, Incarnation: 0}, now)
		return
	}
	if m.State == Alive {
		return
	}
	// A node answering is proof it is up; raise its incarnation so the
	// suspicion it is answering is superseded everywhere.
	u := Update{About: addr, State: Alive, Incarnation: m.Incarnation + 1}
	if n.Table.Apply(u, now) {
		n.queue(u)
		n.logf(now, "%s answered (%s), marked alive at incarnation %d", addr, why, u.Incarnation)
	}
}

// Tick advances the node by one tick and returns the messages it sends.
func (n *Node) Tick(now int64) []Message {
	if n.Down {
		return nil
	}
	var out []Message

	// Timeouts on probes that have not been answered.
	for seq, p := range n.probes {
		if now < p.deadline {
			continue
		}
		if !p.indirect {
			// Direct probe failed: ask others to try before suspecting.
			helpers := n.helpers(p.target, 0)
			if len(helpers) == 0 {
				n.suspect(p.target, now)
				delete(n.probes, seq)
				continue
			}
			p.indirect = true
			p.deadline = now + n.PingTimeout
			for _, h := range helpers {
				out = append(out, Message{From: n.Addr, To: h, Kind: "pingreq", Seq: seq, Target: p.target})
			}
			n.logf(now, "direct ping to %s timed out, asking %d member(s) to probe", p.target, len(helpers))
			continue
		}
		n.suspect(p.target, now)
		delete(n.probes, seq)
	}

	// Suspicion timers.
	for _, m := range n.Table.Snapshot() {
		if m.State != Suspect || m.SuspectAt == 0 {
			continue
		}
		if now-m.SuspectAt >= n.SuspicionTicks {
			u := Update{About: m.Addr, State: Dead, Incarnation: m.Incarnation}
			if n.Table.Apply(u, now) {
				n.queue(u)
				n.logf(now, "%s declared dead after %d ticks of suspicion", m.Addr, n.SuspicionTicks)
			}
		}
	}

	// One protocol round per period.
	if now >= n.nextAt {
		n.nextAt = now + n.ProtocolPeriod
		if target := n.pickTarget(); target != "" {
			n.seq++
			n.probes[n.seq] = &probe{target: target, deadline: now + n.PingTimeout}
			out = append(out, Message{From: n.Addr, To: target, Kind: "ping", Seq: n.seq, Updates: n.takeGossip(n.GossipFanout)})
		}
		// Spread gossip even when there is nobody to probe.
		if len(n.pending) > 0 {
			if target := n.pickTarget(); target != "" {
				out = append(out, Message{From: n.Addr, To: target, Kind: "gossip", Seq: 0, Updates: n.takeGossip(n.GossipFanout)})
			}
		}
	}
	return out
}

// suspect records that a node did not answer.
func (n *Node) suspect(addr string, now int64) {
	m, ok := n.Table.Get(addr)
	if !ok {
		return
	}
	if m.State != Alive {
		return
	}
	u := Update{About: addr, State: Suspect, Incarnation: m.Incarnation}
	if n.Table.Apply(u, now) {
		n.queue(u)
		n.logf(now, "%s marked suspect", addr)
	}
}

// pickTarget chooses a random alive member other than this node. Each node has
// its own seeded generator, so a run is reproducible but the choice is uniform:
// stepping through the list by a fixed amount would only ever reach some of the
// members when the step and the length share a factor.
func (n *Node) pickTarget() string {
	alive := n.Table.Alive()
	candidates := make([]string, 0, len(alive))
	for _, a := range alive {
		if a != n.Addr {
			candidates = append(candidates, a)
		}
	}
	sort.Strings(candidates)
	// Occasionally probe a node believed dead. Without this, a node wrongly
	// declared dead is never spoken to again by anyone, so it can never prove
	// it is up: after a partition heals, the two halves would stay split for
	// ever. Real SWIM gets the same effect from a rejoin path through a seed.
	dead := n.Table.Dead()
	if len(dead) > 0 && (len(candidates) == 0 || n.rng.Intn(4) == 0) {
		return dead[n.rng.Intn(len(dead))]
	}
	if len(candidates) == 0 {
		return ""
	}
	return candidates[n.rng.Intn(len(candidates))]
}

func (n *Node) helpers(exclude string, _ int) []string {
	alive := n.Table.Alive()
	var out []string
	for _, a := range alive {
		if a == n.Addr || a == exclude {
			continue
		}
		out = append(out, a)
	}
	if len(out) > n.IndirectFanout {
		n.rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
		out = out[:n.IndirectFanout]
	}
	return out
}

func (n *Node) logf(now int64, format string, args ...any) {
	n.log = append(n.log, fmt.Sprintf("t=%03d %s: %s", now, n.Addr, fmt.Sprintf(format, args...)))
}

func (n *Node) Log() []string { return n.log }

// Message is one packet between two nodes.
type Message struct {
	From    string
	To      string
	Kind    string
	Seq     uint64
	Target  string
	Relay   string
	Updates []Update
}
