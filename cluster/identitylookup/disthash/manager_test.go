package disthash

import (
	"sync"
	"testing"

	"github.com/asynkron/protoactor-go/actor"
	clustering "github.com/asynkron/protoactor-go/cluster"
)

// TestManager_Race_TopologyUpdateAndGet reproduces the data race reported under
// `go test -race`: topology updates (which swap the Manager's rdv pointer) run
// concurrently with identity lookups (which read that same pointer). Before the
// fix the two paths were unsynchronized; this test pins the synchronization in
// place.
func TestManager_Race_TopologyUpdateAndGet(t *testing.T) {
	system := actor.NewActorSystem()

	// A no-op placement actor so onClusterTopology's Root.Send lands somewhere
	// valid rather than a dead-letter, exercising the real production path.
	placementPid, err := system.Root.SpawnNamed(
		actor.PropsFromFunc(func(actor.Context) {}),
		PartitionActivatorActorName+"-race-test",
	)
	if err != nil {
		t.Fatalf("spawn placement actor: %v", err)
	}
	defer system.Root.PoisonFuture(placementPid).Wait()

	pm := &Manager{
		cluster:        &clustering.Cluster{ActorSystem: system},
		placementActor: placementPid,
		rdv:            clustering.NewRendezvous(),
	}

	identity := &clustering.ClusterIdentity{Kind: "kind", Identity: "grain-1"}

	members := func(n int) []*clustering.Member {
		out := make([]*clustering.Member, n)
		for i := 0; i < n; i++ {
			out[i] = &clustering.Member{
				Id:    "member-" + string(rune('a'+i%26)) + string(rune('a'+i/26)),
				Host:  "127.0.0.1",
				Port:  int32(1000 + i),
				Kinds: []string{"kind"},
			}
		}
		return out
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	const writers = 2
	const readers = 8

	// Topology churn: nodes joining/leaving, swapping rdv.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				count := (i % 9) + 1
				pm.onClusterTopology(&clustering.ClusterTopology{
					TopologyHash: uint64(i),
					Members:      members(count),
				})
			}
		}(w)
	}

	// Concurrent identity lookups (the read path Get exercises).
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// getOwnerAddress is the synchronized read of the rdv pointer.
				// We avoid the network round-trip inside Get to keep the test
				// deterministic; the race is in the pointer access, not the RPC.
				_ = pm.getOwnerAddress(identity)
			}
		}()
	}

	// Run the churn long enough for the race detector to observe any
	// unsynchronized access, then drain.
	const tickers = 4
	for i := 0; i < tickers; i++ {
		// let a batch of operations interleave
		for j := 0; j < 200; j++ {
			_ = pm.getOwnerAddress(identity)
		}
	}
	close(stop)
	wg.Wait()
}
