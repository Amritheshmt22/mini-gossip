package main

import (
	"fmt"
	"testing"
)

func TestTableVersionRules(t *testing.T) {
	tbl := NewTable()
	tbl.Apply(Update{About: "a", State: Alive, Incarnation: 1}, 0)
	if !tbl.Apply(Update{About: "a", State: Suspect, Incarnation: 1}, 1) {
		t.Error("a suspicion at the same incarnation should replace an alive claim")
	}
	if tbl.Apply(Update{About: "a", State: Alive, Incarnation: 1}, 2) {
		t.Error("an alive claim at the same incarnation should not undo a suspicion")
	}
	if !tbl.Apply(Update{About: "a", State: Alive, Incarnation: 2}, 3) {
		t.Error("a higher incarnation should always win")
	}
	if tbl.Apply(Update{About: "a", State: Dead, Incarnation: 1}, 4) {
		t.Error("a lower incarnation should never win")
	}
	if m, _ := tbl.Get("a"); m.State != Alive || m.Incarnation != 2 {
		t.Errorf("final state %+v, want alive at incarnation 2", m)
	}
}

func TestCrashIsDetected(t *testing.T) {
	c := NewCluster(5, 1)
	c.Run(20)
	c.Kill("n2")
	took, ok := c.RunUntil(200, func() bool {
		for _, addr := range c.Addrs {
			if addr == "n2" {
				continue
			}
			dead := c.Nodes[addr].Table.Dead()
			if len(dead) != 1 || dead[0] != "n2" {
				return false
			}
		}
		return true
	})
	if !ok {
		t.Fatalf("the crash was not detected within 200 ticks")
	}
	if took > 60 {
		t.Errorf("detection took %d ticks, which is slower than the timing parameters allow", took)
	}
}

// A node that is suspected only because a packet was lost must come back, and
// it must come back with a higher incarnation so the rumour is superseded.
func TestRefutationRestoresANode(t *testing.T) {
	c := NewCluster(5, 1)
	c.Run(20)
	// n3 is up, but n0 spreads a suspicion about it.
	n0 := c.Nodes["n0"]
	n0.Table.Apply(Update{About: "n3", State: Suspect, Incarnation: 0}, c.Now)
	n0.queue(Update{About: "n3", State: Suspect, Incarnation: 0})
	c.Run(60)
	for _, addr := range c.Addrs {
		if addr == "n3" {
			continue
		}
		m, ok := c.Nodes[addr].Table.Get("n3")
		if !ok {
			t.Fatalf("%s has no entry for n3", addr)
		}
		if m.State != Alive {
			t.Errorf("%s still thinks n3 is %s", addr, m.State)
		}
	}
	// The suspicion must be superseded, not merely forgotten: at least one node
	// should hold n3 at a higher incarnation than the rumour carried.
	superseded := false
	for _, addr := range c.Addrs {
		if addr == "n3" {
			continue
		}
		if m, ok := c.Nodes[addr].Table.Get("n3"); ok && m.Incarnation > 0 {
			superseded = true
		}
	}
	if !superseded {
		t.Error("the suspicion about n3 was never superseded by a higher incarnation")
	}
}

func TestNoFalseDeathsUnderTenPercentLoss(t *testing.T) {
	c := NewCluster(8, 3)
	c.Loss = 0.1
	c.Run(300)
	for _, addr := range c.Addrs {
		if dead := c.Nodes[addr].Table.Dead(); len(dead) > 0 {
			t.Fatalf("%s declared %v dead while every node was up", addr, dead)
		}
	}
	settled, ok := c.RunUntil(300, func() bool {
		converged, _ := c.Converged()
		return converged
	})
	if !ok {
		_, why := c.Converged()
		t.Fatalf("views did not settle after the loss stopped (%d ticks): %s", settled, why)
	}
}

func TestPartitionHeals(t *testing.T) {
	c := NewCluster(6, 5)
	c.Run(20)
	c.Partition(c.Addrs[:2], c.Addrs[2:])
	c.Run(80)
	// The two sides should not agree any more.
	if ok, _ := c.Converged(); ok {
		t.Fatal("the two sides of a split still agree, so the split did nothing")
	}
	c.Heal()
	settled, ok := c.RunUntil(300, func() bool {
		converged, _ := c.Converged()
		return converged
	})
	if !ok {
		_, why := c.Converged()
		t.Fatalf("the cluster did not heal within %d ticks: %s", settled, why)
	}
	for _, addr := range c.Addrs {
		if dead := c.Nodes[addr].Table.Dead(); len(dead) > 0 {
			t.Errorf("%s still lists %v as dead after the heal", addr, dead)
		}
	}
}

func TestConvergenceAcrossSeeds(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		c := NewCluster(7, seed)
		c.Run(40)
		c.Kill(fmt.Sprintf("n%d", seed%7))
		if _, ok := c.RunUntil(200, func() bool {
			agree, _ := c.AgreeOnDead()
			return agree
		}); !ok {
			t.Fatalf("seed %d never agreed on the dead set", seed)
		}
		if ok, why := c.Converged(); !ok {
			t.Fatalf("seed %d views disagree: %s", seed, why)
		}
	}
}

func TestMessageRevivesANodeMarkedDead(t *testing.T) {
	c := NewCluster(3, 1)
	c.Run(10)
	n0 := c.Nodes["n0"]
	n0.Table.Apply(Update{About: "n1", State: Dead, Incarnation: 0}, c.Now)
	if dead := n0.Table.Dead(); len(dead) != 1 {
		t.Fatalf("setup: expected n1 to be dead, got %v", dead)
	}
	// n1 sends anything at all; that is proof it is up.
	n0.Receive(Message{From: "n1", To: "n0", Kind: "ack", Seq: 999}, c.Now+1)
	m, _ := n0.Table.Get("n1")
	if m.State != Alive {
		t.Errorf("hearing from n1 left it as %s", m.State)
	}
	if m.Incarnation != 1 {
		t.Errorf("incarnation %d, want 1 so the death rumour is superseded", m.Incarnation)
	}
}

func TestSuspicionTimesOutToDead(t *testing.T) {
	c := NewCluster(3, 1)
	c.Run(10)
	n0 := c.Nodes["n0"]
	n0.Table.Apply(Update{About: "n2", State: Suspect, Incarnation: 0}, c.Now)
	// Freeze the cluster's other activity by killing the suspects' ability to
	// answer, so only the timer can resolve this.
	c.Kill("n2")
	c.Run(int(n0.SuspicionTicks) + 2)
	m, _ := n0.Table.Get("n2")
	if m.State != Dead {
		t.Errorf("n2 is %s after the suspicion timer, want dead", m.State)
	}
}
