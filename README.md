# Transactional key-value store

An embedded, in-memory Go store for string keys and values. Use a transaction to read several keys, make a decision, and apply the resulting changes together.

## Why transactions matter in modern AI systems

Imagine an AI agent that can run several tool calls in parallel. It has **10 inference credits left**, and two tasks each need to reserve 8 before calling a model. If both tasks read the balance before either writes, both can decide to proceed. Each writes back 2. The store shows 2 credits left even though the agent authorized 16.

Making each read and write thread-safe still leaves a gap between checking the budget and reserving it. The [Go example](#use-it-in-go) puts both steps inside one `Update`. The first task reserves 8 and commits. The second sees 2 and returns an error before it calls the model.

The same problem appears wherever independent parts of an AI application update shared state.

| Workflow | What can go wrong | What belongs in one transaction |
| --- | --- | --- |
| Parallel tool calls | Two results arrive together and one overwrites the other. | Store each result under its call ID and update the session’s list of completed calls. |
| Retried requests | A retry reserves credits twice for the same request. | Check the request ID, record the reservation, and deduct credits only if the ID is new. |
| Multi-step agents | Two workers both pick up the same pending step. | Check that the step is pending, record its owner, and mark it running. |

**Where the transaction ends matters.** Reserve credits in a short transaction, call the model after releasing the lock, then record the outcome in a second transaction. If the network times out, the provider may still have processed the request. Reconcile the reservation against the provider’s record before retrying or refunding it. A local rollback cannot undo an external call.

This store coordinates goroutines sharing one `Store` in one process. It suits local agents, simulations, and tests of those coordination rules. A budget shared across service replicas needs a shared transactional backend. Reservations that must survive a restart need durable storage. The examples above describe application logic built on the store. The store itself has no model or provider dependency.

## How a transaction works

Both the Go API and the shell use [Store.Update](store.go). The write lock covers the entire decision, from the first read through commit or rollback.

```mermaid
flowchart TD
    A["Go application"] --> U["Store.Update"]
    B["CLI<br/>BEGIN"] --> U
    U --> L["Acquire the write lock<br/>and sample the clock"]
    L --> T["Run the callback<br/>with a private transaction"]
    T -->|Get| R["Read staged changes first,<br/>then committed entries"]
    T -->|Set or SetTTL| W["Stage a value<br/>and its optional deadline"]
    T -->|Delete| D["Stage a deletion"]
    R --> F["Callback finishes"]
    W --> F
    D --> F
    F -->|Returns nil| C["Commit all changes<br/>to the shared map"]
    F -->|Returns an error or panics| X["Discard all<br/>staged changes"]
    C --> E["Invalidate the transaction<br/>and release the lock"]
    X --> E
```

The callback can mix reads and writes in any order. If it stages a deletion, a later read of that key sees it as missing. All expiration checks use the time sampled at the start.

## Try it

Use Go 1.25 or later. The library and both commands use only the standard library.

```sh
go run ./cmd/kv demo
go run ./cmd/kv
```

The demo moves 30 credits from Alice to Bob, rolls back a second transfer and rejects an overdraft. Then 20 goroutines each try to spend 10 from a pool of 100. Look for `succeeded=10 failed=10 pool=0`.

The second command opens a fresh store. Paste these lines in order.

```text
SET credits 10
BEGIN
SET credits 2
GET credits
ROLLBACK
GET credits
SET session alice 30s
QUIT
```

The reads print `2` inside the transaction and `10` after rollback. Use `COMMIT` to keep a batch, `DELETE key` to remove a key, and `HELP` for the full syntax. Commands are case-insensitive. The shell splits input on whitespace, so each key and value must be one nonempty token. The Go API supports arbitrary strings.

Keep lines below 1 MiB. Oversized input aborts an open transaction and exits with a nonzero status. A malformed command reports an error and leaves the current transaction open. Nested transactions are rejected. Quitting or reaching EOF rolls back an open transaction. The shell owns a private store, so waiting for input inside a transaction blocks only that session.

## Use it in Go

```go
import (
    "errors"
    "strconv"

    "github.com/aradhyam219/transactional_key_value_store"
)

var ErrInsufficient = errors.New("insufficient credits")

func spendEight(store *kvstore.Store, key string) error {
    return store.Update(func(tx *kvstore.Tx) error {
        raw, found := tx.Get(key)
        if !found {
            return ErrInsufficient
        }
        balance, err := strconv.Atoi(raw)
        if err != nil {
            return err
        }
        if balance < 8 {
            return ErrInsufficient
        }
        tx.Set(key, strconv.Itoa(balance-8))
        return nil
    })
}
```

Start with `var store kvstore.Store`. Call `store.Set("credits", "10")`, then `spendEight(&store, "credits")`. A lookup returns both a string and a boolean so an empty string is distinct from a missing key.

## Guarantees and limits

- **Isolation.** A store-wide write lock serializes updates. The callback sees its own pending changes. Other callers observe the state before or after the transaction. Two separate calls to `Store.Get` can straddle a commit. Read both keys inside one `Update` for a consistent view.
- **Rollback.** Returning nil commits every staged write and deletion. Returning an error discards them. A panic discards them and propagates to the caller. External effects such as sending a message cannot be rolled back.
- **Lock duration.** Use only the supplied transaction in the callback. Calling back into the same store can deadlock. Keep the callback short and synchronous. A slow callback blocks even unrelated keys. Share the store by pointer and keep the transaction in its originating goroutine. Using a transaction after its callback returns panics, including through a copied handle.
- **Lifetime.** Each store lives in one process. Restarting clears the data. There is no disk log, replication, or crash recovery.

## Expiration

`store.SetTTL("session", "alice", 5*time.Minute)` sets a deadline. A nonpositive duration returns `kvstore.ErrInvalidTTL` and preserves the prior value. A plain `Set` removes any previous deadline.

Each transaction samples the clock once at its start. A key due at that instant is already expired. A transaction that runs past a deadline retains its original view. A short TTL set inside a long transaction can therefore expire before another caller sees the value.

Expired entries read as missing. Call `store.PurgeExpired()` to reclaim them and get the number removed. This scans all keys under the write lock. Applications choose when to run it. Tests use `NewWithClock` to advance time deterministically.

## Methodology

### Design

The design targets serializable updates. The outcome of overlapping transactions must match some order in which they ran one at a time. The tests check this rule two ways. The spending test counts which requests succeed, and the transfer test checks what other transactions can observe during a series of commits. The benchmark measures the cost of serializing writers, even when they touch different keys.

### Correctness under contention

The [transaction tests](transaction_test.go) start competing goroutines behind a shared channel. Closing the channel lets them run together. The assertions check the result regardless of which goroutine runs first.

| Experiment | Expected result |
| --- | --- |
| Release 16 clients to spend 8 from a balance of 10. Repeat 10 times. | Exactly one succeeds per round, every other client reports insufficient funds, and the final balance is 2. Checking the success count catches double spending even if the balance looks correct. |
| Start two accounts at 500 each. Eight writers each transfer one credit 50 times from A to B while two observers each take 100 transactional snapshots. | Every snapshot totals 1,000. The final balances are 100 and 900. Checking both balances catches a transfer that silently did nothing. |
| Stage changes, then return an error or panic. | The original values remain visible, new keys stay absent, and subsequent operations can acquire the lock. |
| Check a key at its exact deadline. In a separate test, advance the clock inside an update before setting a short TTL. | The first key is absent at its deadline. The second is visible inside the transaction and expired by the next read after commit. Both tests use an injected clock. |

Run the checks from the repository root.

```sh
go test ./...
go test -race -count=10 ./...
go vet ./...
```

The race detector needs a supported platform and a C compiler. It detects unsynchronized memory access. The competing-spend and transfer tests also check for logical errors that can occur even when every individual access is protected by a lock.

### Benchmark methodology

The [benchmark](cmd/bench/main.go) holds total work fixed at 500,000 updates per scenario in the command below. Each update reads a decimal counter, increments it, and writes it back inside one transaction. Clients start together and issue the next update as soon as the previous one returns. The command checks every final counter before printing results.

Compare one client with eight to measure the effect of contention. Repeat with a separate key for each client to see whether independent updates scale better. These measurements cover local state management. Model inference, network calls, and disk I/O are outside the timed workload.

```sh
go build -o ./bench ./cmd/bench
GOMAXPROCS=2 ./bench -ops 500000 -clients 8
```

Run the second command three times and take the median of each metric for each row. Throughput uses wall time from releasing the clients to their completion. Latency includes lock wait and the callback. The command keeps one duration per operation and sorts the samples after timing. Percentiles use the nearest rank.

## Benchmark results

The single-client rows provide a baseline. These are the medians of three runs for each metric on Linux amd64, Go 1.27.5, with a two-CPU quota on an Intel Xeon Platinum 8573C. Timings depend on scheduling and machine load.

| Keys | Clients | Updates/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Shared | 1 | 731,443 | 315 ns | 983 ns | 3,501 ns |
| Shared | 8 | 639,871 | 349 ns | 1,075 ns | 6,156 ns |
| Per client | 1 | 805,812 | 312 ns | 827 ns | 2,154 ns |
| Per client | 8 | 658,367 | 364 ns | 1,048 ns | 5,454 ns |

With one client both key layouts exercise one counter, so the spread between those rows illustrates run-to-run noise.

Eight clients increased p99 latency in both workloads. Even independent keys share one write lock. This keeps the isolation rule simple and makes multi-key updates atomic, at the cost of serializing unrelated writes. Ordinary reads can run in parallel. A transaction stores only its changed keys, so committing takes work proportional to the number of distinct keys it touched with writes or deletes.
