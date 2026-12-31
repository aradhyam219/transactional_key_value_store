# Transactional key-value store

An embedded, in-memory Go store for string keys and values. A transaction can check a balance and spend credits in one atomic operation. If two clients each try to spend 8 from a balance of 10, exactly one succeeds and the balance ends at 2.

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

## Verify

```sh
go test ./...
go test -race -count=10 ./...
go vet ./...
```

The race detector needs a supported platform and a C compiler. It detects unsynchronized memory access. The competing-spend and transfer tests also check for logical errors that can occur even when every individual access is protected by a lock.

## Benchmark

Each operation reads a decimal string, increments it, and writes it back inside one transaction. Clients start together and issue the next update as soon as the previous one returns. The command checks every final counter before printing results. Use one shared counter to exercise contention and one counter per client to see what the global lock costs even when keys differ.

```sh
go build -o ./bench ./cmd/bench
GOMAXPROCS=2 ./bench -ops 500000 -clients 8
```

The single-client rows provide a baseline. These are the medians of three runs for each metric on Linux amd64, Go 1.27.5, with a two-CPU quota on an Intel Xeon Platinum 8573C. Timings depend on scheduling and machine load.

| Keys | Clients | Updates/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Shared | 1 | 731,443 | 315 ns | 983 ns | 3,501 ns |
| Shared | 8 | 639,871 | 349 ns | 1,075 ns | 6,156 ns |
| Per client | 1 | 805,812 | 312 ns | 827 ns | 2,154 ns |
| Per client | 8 | 658,367 | 364 ns | 1,048 ns | 5,454 ns |

Throughput uses wall time from releasing the clients to their completion. Latency includes lock wait and the callback. The command keeps one duration per operation and sorts the samples after timing. Percentiles use the nearest rank. With one client both key layouts exercise one counter, so the spread between those rows illustrates run-to-run noise.

Eight clients increased p99 latency in both workloads. Even independent keys share one write lock. This keeps the isolation rule simple and makes multi-key updates atomic, at the cost of serializing unrelated writes. Ordinary reads can run in parallel. A transaction stores only its changed keys, so committing takes work proportional to the number of distinct keys it touched with writes or deletes.
