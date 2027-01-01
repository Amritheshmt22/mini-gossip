# mini-gossip

A SWIM-style cluster membership protocol in Go, running in a deterministic
simulation. Nodes ping each other, probe indirectly before declaring anyone dead,
spread what they learn as gossip, and refute rumours about themselves with a
higher incarnation number.

There are no sockets and no goroutines: a tick delivers the messages that are
due, then each node acts. That is the point. Failure detection is a timing
problem, and a real clock cannot be replayed, so a scenario that went wrong once
can never be reproduced. Here, the same seed gives the same run, every time.

```
$ ./mini-gossip demo
cluster of 5 nodes, seed 1
after 30 ticks every node agrees on the membership

crashing n0 at tick 30

every live node agreed n0 was dead after 26 ticks
messages sent 148, delivered 144, dropped 0
```

## What it does

* **Failure detection without a coordinator.** Every protocol period a node
  picks another node at random and pings it. If the ping is not answered it asks
  a couple of other members to try on its behalf, and only then does it start
  suspecting.
* **Suspicion with a timer.** A suspect is not dead yet: a suspicion starts a
  timer, and if the node answers anything at all before it runs out, the
  suspicion is dropped. If the timer runs out, the node is declared dead.
* **Incarnations.** A node that hears a rumour about itself (suspected or dead)
  increments its own incarnation and gossips "alive" at the higher number. A
  higher incarnation always wins, so the rumour is superseded everywhere rather
  than argued about.
* **Gossip.** Every message carries recent membership updates, and any update
  that changes a node's view is queued to be passed on. That is how news reaches
  the whole cluster in a few rounds without anyone broadcasting.
* **Partitions.** The simulator can split the cluster in two, and a healed split
  converges again: nodes on each side wrongly mark the other side dead, then the
  first message that crosses the healed split proves otherwise.

## How it works

**A membership update** is `{about, state, incarnation}`. Each node folds
updates into a table with one rule: a higher incarnation always wins, and at the
same incarnation a stronger state wins, `alive < suspect < dead`. Because every
node applies the same rule, every node that has seen the same updates holds the
same table.

**One round**, per node, every `ProtocolPeriod` ticks:

1. pick a random member and ping it, piggybacking up to three gossip updates
2. no answer within the timeout: ask up to two other members to ping it for you,
   and relay their answer back (an indirect probe, so one bad link does not get
   a healthy node killed)
3. no answer from anyone: mark it suspect and start the suspicion timer
4. timer expires: mark it dead and gossip that
5. any message from a node that is marked suspect or dead marks it alive again,
   with a higher incarnation

**Timing** is in ticks and is set from the network delay: a probe has to outlive
a full round trip, or every ping times out before its own answer arrives. The
suspicion timer is eight round trips, which is what makes a lost packet a
non-event and a real crash a suspicion that sticks.

**The simulator** has a virtual clock, a fixed delivery delay, an optional
packet loss rate, and partitions. `RunUntil` lets a test say "run until every
node agrees", which is the only sane way to write an assertion about a gossip
protocol.

## Key files

| file | what is in it |
| --- | --- |
| `member.go` | states, versioned updates, the membership table and its rules |
| `swim.go` | a node: probes, indirect probes, suspicion, refutation, gossip |
| `cluster.go` | the simulated network: delay, loss, partitions, convergence checks |
| `main.go` | `demo`, `partition`, `converge`, `lossy` |
| `swim_test.go` | 8 tests, including loss, partition heal and refutation |

## How to run

```sh
go build -o mini-gossip .

./mini-gossip demo                          # 5 nodes, crash one, watch detection
./mini-gossip partition -nodes 6            # split the cluster, then heal it
./mini-gossip converge -nodes 10            # how fast a crash spreads
./mini-gossip lossy -nodes 8 -loss 0.1      # packet loss, no crashes
```

Tests:

```sh
go test ./...
```

## What the tests check

8 tests. The interesting ones:

* **Detection.** `TestCrashIsDetected` kills a node and requires every survivor
  to agree it is dead, and to do it within the timing the parameters allow.
* **No false deaths.** `TestNoFalseDeathsUnderTenPercentLoss` runs eight nodes
  with 10% packet loss for 300 ticks: no node may be declared dead while it is
  up, and the views must settle again once the loss stops.
* **Refutation.** `TestRefutationRestoresANode` spreads a false suspicion and
  requires the node to come back alive at a higher incarnation, everywhere.
* **Partition.** `TestPartitionHeals` splits six nodes in two, requires the
  halves to disagree, then heals and requires full agreement with nobody dead.
* **Version rules.** `TestTableVersionRules` pins the comparison rule itself:
  higher incarnation wins, stronger state wins at the same incarnation, and a
  lower incarnation never overwrites anything.
* **Convergence over seeds.** `TestConvergenceAcrossSeeds` does the whole thing
  for eight seeds with a different node killed in each.

Measured runs:

| scenario | result |
| --- | --- |
| 5 nodes, one crash | detected and agreed by every survivor in 26 ticks |
| 8 nodes, 10% packet loss, 300 ticks | 0 false deaths, views settled 14 ticks after the loss stopped |
| 6 nodes, split 2/3 then healed | full agreement, nobody left dead |
| 12 nodes, 20% packet loss, 400 ticks | 1 false death |

That last row is the honest one: at 20% loss the suspicion timer occasionally
expires before a refutation can get through. Real deployments raise the fanout
or the timer; this one does neither, and the README says so rather than tuning
the test until it looks clean.

## The bugs this project found

**Sequence numbers are per sender.** A probe was matched to its answer by
sequence number alone. Sequence numbers are local counters, so node B's answer
to its own probe number 5 cancelled node A's probe number 5, about a completely
different node. The visible symptom was silence: probes vanished before they
could time out, so a crashed node was never detected at all. The fix is to
require the answer to come from the node that was probed.

**A probe timeout shorter than a round trip.** With a timeout of two ticks and a
round trip of two ticks, the timeout always won: every single ping timed out and
every node suspected every other node. Nothing crashed; the cluster just spent
its whole life suspecting itself. The timeout is now derived from the network
delay, not typed in.

**Dead nodes were never spoken to again.** Only alive members were probed, so a
node that had been wrongly declared dead could never prove it was up. After a
partition healed, the two halves stayed split for ever because nobody ever
contacted the other side. The fix is to probe a dead node occasionally, which is
the simulation's version of a rejoin path through a seed node.

**The convergence check could never pass.** My first `Converged()` compared
whole membership tables between nodes. A node's table never contains itself, so
two nodes' tables could never be identical and the check was guaranteed to fail
even when the cluster agreed perfectly. It now compares, for each node, what
every other node believes about it, which is the property that actually matters.

## Limits, honestly

* **A simulation, not a network.** No sockets, no goroutines, no real time. The
  protocol logic is the real thing, but nothing here has met a real packet.
* **Fixed delay and independent loss.** Every message takes the same number of
  ticks and drops independently. Real networks reorder, delay unevenly and lose
  in bursts, which is exactly when a failure detector misbehaves.
* **No join or leave.** The cluster is fixed at startup; real SWIM has a join
  path and a seed list, and this only fakes the rejoin half of it.
* **Dead nodes are re-probed at a fixed rate.** A real implementation uses a
  suspicion mechanism with a timeout proportional to the cluster size.
* **No dissemination limit.** Updates are re-gossiped without an age, so a very
  long run keeps a little more state than it needs.

## What I learned

A failure detector is a bet, and every parameter is part of the bet. Too short a
timeout and you kill healthy nodes; too long and a real failure goes unnoticed
for a while. What makes SWIM work is not the ping, it is the indirect probe and
the suspicion timer: two independent chances to be wrong before a node is
declared dead, plus a way for the accused to answer back.

The bugs were the real lesson. Three of the four were about identity and
addressing rather than about consensus: a sequence number that was not unique
across senders, a check that compared things that could never be equal, and a
probe list that excluded exactly the nodes that needed probing. None of them
produced an error, and all of them produced a cluster that quietly agreed on
something false.

## AI assistance

Built with an AI assistant (Claude, through Instinct) doing the implementation,
the tests and this README, working from a request for a bigger interview-worthy
project. The design, the bugs and the limits are described above; read it as
assisted work rather than hand-written code.
