package main

import (
	"fmt"
	"math/rand"
	"sort"
)

// Cluster is a simulated network of nodes with a virtual clock. There are no
// goroutines and no sockets: a tick delivers what is due, then each node acts.
// That is what makes a failure-detection protocol testable at all, because
// timing is the whole problem and a real clock cannot be replayed.
type Cluster struct {
	Nodes     map[string]*Node
	Addrs     []string
	Now       int64
	rng       *rand.Rand
	Loss      float64
	Delay     int64
	queue     []delivery
	partition map[string]int
	sent      int
	dropped   int
	delivered int
}

type delivery struct {
	at  int64
	msg Message
}

func NewCluster(size int, seed int64) *Cluster {
	c := &Cluster{
		Nodes:     map[string]*Node{},
		Now:       0,
		rng:       rand.New(rand.NewSource(seed)),
		Delay:     1,
		partition: map[string]int{},
	}
	for i := 0; i < size; i++ {
		addr := fmt.Sprintf("n%d", i)
		c.Addrs = append(c.Addrs, addr)
		n := NewNode(addr, seed*1000+int64(i))
		// A probe must outlive a full round trip, or every ping times out
		// before its own answer can arrive: two hops of delay plus one tick of
		// slack, because the tick that times a probe out runs before delivery.
		n.PingTimeout = 2*c.Delay + 1
		n.SuspicionTicks = 8 * n.PingTimeout
		c.Nodes[addr] = n
	}
	for _, addr := range c.Addrs {
		for _, other := range c.Addrs {
			if addr != other {
				c.Nodes[addr].Join(other)
			}
		}
	}
	return c
}

// Send puts a message on the wire, unless a partition or packet loss eats it.
func (c *Cluster) Send(m Message) {
	if m.From == m.To {
		return
	}
	c.sent++
	fromSide, okFrom := c.partition[m.From]
	toSide, okTo := c.partition[m.To]
	if okFrom && okTo && fromSide != toSide {
		c.dropped++
		return
	}
	if c.Loss > 0 && c.rng.Float64() < c.Loss {
		c.dropped++
		return
	}
	c.queue = append(c.queue, delivery{at: c.Now + c.Delay, msg: m})
}

// Step advances the simulation by one tick.
func (c *Cluster) Step() {
	c.Now++
	// Nodes act on what they already know.
	var outbound []Message
	for _, addr := range c.Addrs {
		outbound = append(outbound, c.Nodes[addr].Tick(c.Now)...)
	}
	for _, m := range outbound {
		c.Send(m)
	}
	// Then the network delivers what is due. Replies are queued by Send, so the
	// pending list is swapped out first: appending to the slice being iterated
	// and then replacing it would throw away every reply.
	pending := c.queue
	c.queue = nil
	var keep []delivery
	for _, d := range pending {
		if d.at > c.Now {
			keep = append(keep, d)
			continue
		}
		c.delivered++
		target, ok := c.Nodes[d.msg.To]
		if !ok {
			continue
		}
		for _, reply := range target.Receive(d.msg, c.Now) {
			c.Send(reply)
		}
	}
	c.queue = append(keep, c.queue...)
}

func (c *Cluster) Run(ticks int) {
	for i := 0; i < ticks; i++ {
		c.Step()
	}
}

// RunUntil runs until the condition holds or the limit is reached, returning
// how many ticks it took.
func (c *Cluster) RunUntil(limit int, cond func() bool) (int, bool) {
	for i := 0; i < limit; i++ {
		if cond() {
			return i, true
		}
		c.Step()
	}
	return limit, cond()
}

func (c *Cluster) Kill(addr string) {
	if n, ok := c.Nodes[addr]; ok {
		n.Down = true
	}
}

func (c *Cluster) Revive(addr string) {
	if n, ok := c.Nodes[addr]; ok {
		n.Down = false
	}
}

// Partition puts each group on its own side of a network split.
func (c *Cluster) Partition(groups ...[]string) {
	c.partition = map[string]int{}
	for side, group := range groups {
		for _, addr := range group {
			c.partition[addr] = side
		}
	}
}

func (c *Cluster) Heal() { c.partition = map[string]int{} }

// View returns what every live node believes, for printing and comparing.
func (c *Cluster) View() map[string]string {
	out := map[string]string{}
	for addr, n := range c.Nodes {
		if n.Down {
			continue
		}
		out[addr] = n.Table.Fingerprint()
	}
	return out
}

// Converged reports whether every live node agrees about every other node. It
// compares each subject separately, because a node's own table never contains
// itself: comparing whole tables would always find a difference that is not one.
func (c *Cluster) Converged() (bool, string) {
	for _, subject := range c.Addrs {
		if c.Nodes[subject].Down {
			continue // a downed node has no opinion to compare
		}
		var first State
		var firstAddr string
		for _, viewer := range c.Addrs {
			n := c.Nodes[viewer]
			if n.Down || viewer == subject {
				continue
			}
			m, ok := n.Table.Get(subject)
			if !ok {
				return false, fmt.Sprintf("%s has no entry for %s", viewer, subject)
			}
			if firstAddr == "" {
				first, firstAddr = m.State, viewer
				continue
			}
			if m.State != first {
				return false, fmt.Sprintf("%s thinks %s is %s, %s thinks %s", firstAddr, subject, first, viewer, m.State)
			}
		}
	}
	return true, ""
}

// AgreeOnDead reports whether every live node lists the same dead nodes, which
// is the property that matters after a crash.
func (c *Cluster) AgreeOnDead() (bool, string) {
	var first string
	var firstAddr string
	for _, addr := range c.Addrs {
		n := c.Nodes[addr]
		if n.Down {
			continue
		}
		dead := fmt.Sprint(n.Table.Dead())
		if first == "" {
			first, firstAddr = dead, addr
			continue
		}
		if dead != first {
			return false, fmt.Sprintf("%s thinks %s, %s thinks %s", firstAddr, first, addr, dead)
		}
	}
	return true, ""
}

// Events collects the logs of every node, in order, for printing.
func (c *Cluster) Events() []string {
	var all []string
	for _, addr := range c.Addrs {
		all = append(all, c.Nodes[addr].Log()...)
	}
	sort.Strings(all)
	return all
}

func (c *Cluster) Stats() string {
	return fmt.Sprintf("messages sent %d, delivered %d, dropped %d", c.sent, c.delivered, c.dropped)
}
