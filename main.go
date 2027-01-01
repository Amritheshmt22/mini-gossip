// mini-gossip is a SWIM-style cluster membership protocol: nodes ping each
// other, probe indirectly before declaring anyone dead, spread what they learn
// as gossip, and refute rumours about themselves with a higher incarnation
// number. Everything runs in a deterministic simulation, so a failure scenario
// can be replayed exactly.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
)

const usage = `mini-gossip - SWIM cluster membership in a deterministic simulation

usage:
  mini-gossip demo       [flags]   five nodes, one crash, watch it get detected
  mini-gossip partition  [flags]   split the cluster, then heal it
  mini-gossip converge   [flags]   how many rounds until every node agrees
  mini-gossip lossy      [flags]   run with packet loss and no crashes

flags:
  -nodes  number of nodes (default 5)
  -seed   random seed (default 1)
  -ticks  how long to run (default 200)
  -loss   packet loss from 0 to 1 (default 0)
`

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	nodes := fs.Int("nodes", 5, "number of nodes")
	seed := fs.Int64("seed", 1, "random seed")
	ticks := fs.Int("ticks", 200, "ticks to run")
	loss := fs.Float64("loss", 0, "packet loss")
	fs.Parse(os.Args[2:])

	switch cmd {
	case "demo":
		runDemo(*nodes, *seed, *ticks)
	case "partition":
		runPartition(*nodes, *seed, *ticks)
	case "converge":
		runConverge(*nodes, *seed, *ticks)
	case "lossy":
		runLossy(*nodes, *seed, *ticks, *loss)
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "mini-gossip: unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
}

func runDemo(size int, seed int64, ticks int) {
	c := NewCluster(size, seed)
	fmt.Printf("cluster of %d nodes, seed %d\n", size, seed)
	c.Run(30)
	converged, why := c.Converged()
	if !converged {
		fmt.Printf("after 30 ticks the views differ: %s\n", why)
	} else {
		fmt.Println("after 30 ticks every node agrees on the membership")
	}
	fmt.Printf("\ncrashing %s at tick %d\n\n", c.Addrs[0], c.Now)
	c.Kill(c.Addrs[0])

	took, detected := c.RunUntil(ticks, func() bool {
		ok, _ := c.AgreeOnDead()
		if !ok {
			return false
		}
		for _, addr := range c.Addrs[1:] {
			dead := c.Nodes[addr].Table.Dead()
			if len(dead) != 1 || dead[0] != c.Addrs[0] {
				return false
			}
		}
		return true
	})
	fmt.Printf("every live node agreed %s was dead after %d ticks\n", c.Addrs[0], took)
	if !detected {
		fmt.Printf("not detected within %d ticks\n", ticks)
	}
	fmt.Printf("%s\n", c.Stats())
	fmt.Println("\nwhat the nodes saw:")
	for _, e := range c.Events() {
		fmt.Printf("  %s\n", e)
	}
	fmt.Println("\nfinal views:")
	for _, addr := range c.Addrs[1:] {
		fmt.Printf("  %s: alive %v dead %v\n", addr, c.Nodes[addr].Table.Alive(), c.Nodes[addr].Table.Dead())
	}
}

func runPartition(size int, seed int64, ticks int) {
	if size < 4 {
		fmt.Fprintln(os.Stderr, "mini-gossip: a partition demo needs at least 4 nodes")
		os.Exit(2)
	}
	c := NewCluster(size, seed)
	c.Run(20)
	left := c.Addrs[:2]
	right := c.Addrs[2:]
	fmt.Printf("cluster of %d nodes, splitting into %v and %v\n\n", size, left, right)
	c.Partition(left, right)
	c.Run(60)
	fmt.Println("after 60 ticks on either side of the split:")
	for _, addr := range c.Addrs {
		fmt.Printf("  %s: alive %v dead %v\n", addr, c.Nodes[addr].Table.Alive(), c.Nodes[addr].Table.Dead())
	}
	fmt.Println("\nhealing the split")
	c.Heal()
	took, ok := c.RunUntil(ticks, func() bool {
		converged, _ := c.Converged()
		return converged
	})
	fmt.Printf("every node agreed again after %d ticks (converged: %v)\n", took, ok)
	fmt.Printf("%s\n", c.Stats())
	fmt.Println("\nfinal views:")
	for _, addr := range c.Addrs {
		fmt.Printf("  %s: alive %v dead %v\n", addr, c.Nodes[addr].Table.Alive(), c.Nodes[addr].Table.Dead())
	}
}

func runConverge(size int, seed int64, ticks int) {
	c := NewCluster(size, seed)
	c.Run(10)
	// Make one membership change and measure how fast it spreads.
	target := c.Addrs[0]
	c.Kill(target)
	took, ok := c.RunUntil(ticks, func() bool {
		agree, _ := c.AgreeOnDead()
		return agree
	})
	fmt.Printf("%d nodes, one crash, everyone agreed after %d ticks (settled: %v)\n", size, took, ok)
	fmt.Printf("%s\n", c.Stats())
	fmt.Printf("ticks per node: %.1f\n", float64(took)/float64(size))
}

func runLossy(size int, seed int64, ticks int, loss float64) {
	c := NewCluster(size, seed)
	c.Loss = loss
	c.Run(ticks)
	fmt.Printf("%d nodes, %.0f%% packet loss, %d ticks, no crashes\n", size, loss*100, ticks)
	fmt.Printf("%s\n", c.Stats())
	falseDeaths := 0
	for _, addr := range c.Addrs {
		falseDeaths += len(c.Nodes[addr].Table.Dead())
	}
	fmt.Printf("false death reports: %d\n", falseDeaths)
	if falseDeaths > 0 {
		fmt.Println("a node was declared dead while it was up")
		os.Exit(1)
	}
	// After the stress, give the cluster a quiet stretch and require it to
	// settle: a suspicion that clears is normal, one that sticks is not.
	settled, ok := c.RunUntil(300, func() bool {
		converged, _ := c.Converged()
		return converged
	})
	if !ok {
		_, why := c.Converged()
		fmt.Printf("views did not settle within %d more ticks: %s\n", settled, why)
		os.Exit(1)
	}
	fmt.Printf("views settled again %d ticks after the loss stopped\n", settled)
	_ = errors.New
}
