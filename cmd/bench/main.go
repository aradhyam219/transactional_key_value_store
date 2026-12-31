// Command bench measures atomic read-modify-write updates (Get, increment,
// Set) in a single Store.Update per operation, with integer-string counters.
// It compares a shared hot counter against disjoint per-client keys, at
// 1 client and at -clients clients.
package main

import (
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	kvstore "github.com/aradhyam219/transactional_key_value_store"
)

const (
	maxOps     = 10_000_000
	maxClients = 4096
)

type result struct {
	workload  string
	clients   int
	final     string // verified final counter count(s), compactly encoded
	opsPerSec float64
	p50       time.Duration
	p95       time.Duration
	p99       time.Duration
}

func main() {
	os.Exit(run())
}

func run() int {
	ops := flag.Int("ops", 100_000, "fixed total operations per scenario (1..10M)")
	clients := flag.Int("clients", 4, "comparisons use 1 and this many clients (2..4096, <= -ops)")
	flag.Parse()

	if *ops < 1 || *ops > maxOps {
		fmt.Fprintf(os.Stderr, "invalid -ops %d: must be 1..%d\n", *ops, maxOps)
		flag.Usage()
		return 2
	}
	if *clients < 2 || *clients > maxClients || *clients > *ops {
		fmt.Fprintf(os.Stderr, "invalid -clients %d: must be 2..%d and <= -ops (%d)\n", *clients, maxClients, *ops)
		flag.Usage()
		return 2
	}

	fmt.Printf("bench ops=%d clients=1,%d workloads=shared,disjoint op=Update(Get+increment+Set) value=integer-string latency=per-Update\n",
		*ops, *clients)

	results := make([]result, 0, 4)
	for _, clientCount := range []int{1, *clients} {
		for _, shared := range []bool{true, false} {
			r, err := runScenario(shared, *ops, clientCount)
			if err != nil {
				name := "disjoint"
				if shared {
					name = "shared"
				}
				fmt.Fprintf(os.Stderr, "FAILED workload=%s clients=%d: %v\n", name, clientCount, err)
				return 1
			}
			results = append(results, r)
		}
	}

	fmt.Printf("\n%-9s %8s %-22s %14s %10s %10s %10s\n", "workload", "clients", "verified_final", "ops/s", "p50", "p95", "p99")
	for _, r := range results {
		fmt.Printf("%-9s %8d %-22s %14.1f %10s %10s %10s\n",
			r.workload, r.clients, r.final, r.opsPerSec, r.p50, r.p95, r.p99)
	}
	return 0
}

// runScenario runs one workload with a fresh store. Work is split unevenly
// but exactly: the first ops%clients clients do one extra operation.
func runScenario(shared bool, ops, clients int) (result, error) {
	store := &kvstore.Store{} // zero-value Store
	workload := "disjoint"
	if shared {
		workload = "shared"
	}

	base, extra := ops/clients, ops%clients
	count := func(id int) int {
		if id < extra {
			return base + 1
		}
		return base
	}
	offset := func(id int) int {
		if id < extra {
			return id * (base + 1)
		}
		return extra*(base+1) + (id-extra)*base
	}

	// One flat, preallocated latency slice partitioned by client: each
	// goroutine writes only its own region, so the hot loop has no shared
	// metrics contention and no gather copy is needed afterwards.
	latencies := make([]time.Duration, ops)
	errs := make([]error, clients)

	var ready, workers sync.WaitGroup
	ready.Add(clients)
	workers.Add(clients)
	start := make(chan struct{})

	for id := 0; id < clients; id++ {
		go func(id int) {
			defer workers.Done()
			key := "bench:disjoint:counter:" + strconv.Itoa(id)
			if shared {
				key = "bench:shared:counter"
			}
			increment := func(tx *kvstore.Tx) error {
				value := 0
				if raw, ok := tx.Get(key); ok {
					parsed, err := strconv.Atoi(raw)
					if err != nil {
						return fmt.Errorf("client %d: counter %q is not an integer string %q: %w", id, key, raw, err)
					}
					value = parsed
				}
				tx.Set(key, strconv.Itoa(value+1))
				return nil
			}

			ready.Done()
			<-start
			off := offset(id)
			for n := 0; n < count(id); n++ {
				started := time.Now()
				err := store.Update(increment)
				latencies[off+n] = time.Since(started)
				if err != nil {
					errs[id] = fmt.Errorf("client %d operation %d: %w", id, n, err)
					return
				}
			}
		}(id)
	}

	ready.Wait()
	begin := time.Now()
	close(start)
	workers.Wait()
	elapsed := time.Since(begin)

	for _, err := range errs {
		if err != nil {
			return result{}, err
		}
	}

	final, err := verify(store, shared, ops, clients, count)
	if err != nil {
		return result{}, err
	}

	slices.Sort(latencies)
	return result{
		workload:  workload,
		clients:   clients,
		final:     final,
		opsPerSec: float64(ops) / elapsed.Seconds(),
		p50:       percentile(latencies, 50),
		p95:       percentile(latencies, 95),
		p99:       percentile(latencies, 99),
	}, nil
}

// verify checks the final counters and returns a compact encoding of the
// verified counts: "100000" for the shared key, and e.g. "25000x4" or
// "4x1,3x2" (count x number of clients) for disjoint keys.
func verify(store *kvstore.Store, shared bool, ops, clients int, count func(int) int) (string, error) {
	check := func(key string, want int) error {
		raw, ok := store.Get(key)
		got := 0
		if ok {
			parsed, err := strconv.Atoi(raw)
			if err != nil {
				return fmt.Errorf("verify %q: value %q is not an integer string: %w", key, raw, err)
			}
			got = parsed
		}
		if got != want {
			return fmt.Errorf("verify %q: got %d, want %d", key, got, want)
		}
		return nil
	}

	if shared {
		if err := check("bench:shared:counter", ops); err != nil {
			return "", err
		}
		return strconv.Itoa(ops), nil
	}
	for id := 0; id < clients; id++ {
		if err := check("bench:disjoint:counter:"+strconv.Itoa(id), count(id)); err != nil {
			return "", err
		}
	}
	base, extra := ops/clients, ops%clients
	switch {
	case clients == 1:
		return strconv.Itoa(ops), nil
	case extra == 0:
		return fmt.Sprintf("%dx%d", base, clients), nil
	default:
		return fmt.Sprintf("%dx%d,%dx%d", base+1, extra, base, clients-extra), nil
	}
}

// percentile returns the pct-th percentile of an ascending-sorted slice
// using the nearest-rank method.
func percentile(sorted []time.Duration, pct int) time.Duration {
	rank := (pct*len(sorted) + 99) / 100
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
