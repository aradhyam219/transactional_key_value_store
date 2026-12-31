package kvstore_test

import (
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aradhyam219/transactional_key_value_store"
)

var errRollback = errors.New("rollback")
var errInsufficient = errors.New("insufficient funds")

func assertValue(t *testing.T, get func(string) (string, bool), key, want string, found bool) {
	t.Helper()
	if value, ok := get(key); value != want || ok != found {
		t.Errorf("Get(%q) = %q, %t; want %q, %t", key, value, ok, want, found)
	}
}

func mustSetTTL(t *testing.T, set func(string, string, time.Duration) error, key, value string, ttl time.Duration) {
	t.Helper()
	if err := set(key, value, ttl); err != nil {
		t.Fatalf("SetTTL(%q): %v", key, err)
	}
}

func TestStagedCommitReadsOwnWrites(t *testing.T) {
	var store kvstore.Store // zero value must be usable
	store.Set("a", "old")
	store.Set("b", "keep")
	store.Set("gone", "x")

	err := store.Update(func(tx *kvstore.Tx) error {
		assertValue(t, tx.Get, "a", "old", true)
		tx.Set("a", "new")
		assertValue(t, tx.Get, "a", "new", true) // read own write
		tx.Delete("gone")
		tx.Delete("never-existed")
		assertValue(t, tx.Get, "gone", "", false) // read own delete
		tx.Set("created", "")
		assertValue(t, tx.Get, "created", "", true) // empty is present, not missing
		tx.Delete("b")
		tx.Set("b", "resurrected")
		assertValue(t, tx.Get, "b", "resurrected", true)
		return nil
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	assertValue(t, store.Get, "a", "new", true)
	assertValue(t, store.Get, "b", "resurrected", true)
	assertValue(t, store.Get, "gone", "", false)
	assertValue(t, store.Get, "created", "", true)
}

func TestRollbackOnError(t *testing.T) {
	var store kvstore.Store
	store.Set("balance", "10")
	store.Set("other", "keep")

	err := store.Update(func(tx *kvstore.Tx) error {
		tx.Set("balance", "0")
		tx.Delete("other")
		tx.Set("new", "x")
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("Update error = %v; want %v", err, errRollback)
	}
	assertValue(t, store.Get, "balance", "10", true)
	assertValue(t, store.Get, "other", "keep", true)
	assertValue(t, store.Get, "new", "", false)
}

func TestRollbackOnPanicPropagatesAndUnlocks(t *testing.T) {
	var store kvstore.Store
	store.Set("balance", "10")

	func() {
		defer func() {
			if recovered := recover(); recovered != "boom" {
				t.Fatalf("recovered = %v; want %q to propagate", recovered, "boom")
			}
		}()
		_ = store.Update(func(tx *kvstore.Tx) error {
			tx.Set("balance", "999")
			tx.Set("new", "x")
			panic("boom")
		})
		t.Fatal("Update returned normally after callback panic")
	}()

	// The store lock must have been released on the panic path.
	assertValue(t, store.Get, "balance", "10", true)
	assertValue(t, store.Get, "new", "", false)
	if err := store.Update(func(tx *kvstore.Tx) error {
		tx.Set("after", "ok")
		return nil
	}); err != nil {
		t.Fatalf("Update after panic: %v", err)
	}
	assertValue(t, store.Get, "after", "ok", true)
}

func TestInvalidTTLStoreAndTx(t *testing.T) {
	t.Run("store", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		store := kvstore.NewWithClock(func() time.Time { return now })
		if store == nil {
			t.Fatal("NewWithClock returned nil")
		}
		if err := store.SetTTL("new", "v", 0); !errors.Is(err, kvstore.ErrInvalidTTL) {
			t.Fatalf("SetTTL ttl=0 error = %v; want ErrInvalidTTL", err)
		}
		assertValue(t, store.Get, "new", "", false)

		mustSetTTL(t, store.SetTTL, "k", "orig", 10*time.Second)
		if err := store.SetTTL("k", "bad", -time.Second); !errors.Is(err, kvstore.ErrInvalidTTL) {
			t.Fatalf("SetTTL ttl<0 error = %v; want ErrInvalidTTL", err)
		}
		assertValue(t, store.Get, "k", "orig", true) // value unchanged
		now = now.Add(10 * time.Second)
		assertValue(t, store.Get, "k", "", false) // original TTL unchanged
	})

	t.Run("tx", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		store := kvstore.NewWithClock(func() time.Time { return now })
		store.Set("k", "orig")

		var errK, errOther error
		var kValue string
		var kFound, otherFound bool
		err := store.Update(func(tx *kvstore.Tx) error {
			errK = tx.SetTTL("k", "bad", 0)
			kValue, kFound = tx.Get("k")
			errOther = tx.SetTTL("other", "bad", -time.Second)
			_, otherFound = tx.Get("other")
			tx.Set("committed", "yes")
			return nil
		})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if !errors.Is(errK, kvstore.ErrInvalidTTL) {
			t.Errorf("tx.SetTTL ttl=0 error = %v; want ErrInvalidTTL", errK)
		}
		if !errors.Is(errOther, kvstore.ErrInvalidTTL) {
			t.Errorf("tx.SetTTL ttl<0 error = %v; want ErrInvalidTTL", errOther)
		}
		if kValue != "orig" || !kFound {
			t.Errorf("tx.Get(k) after invalid SetTTL = %q, %t; want %q, true", kValue, kFound, "orig")
		}
		if otherFound {
			t.Error("tx.Get(other) found after invalid SetTTL; want absent")
		}
		assertValue(t, store.Get, "k", "orig", true)
		assertValue(t, store.Get, "other", "", false)
		assertValue(t, store.Get, "committed", "yes", true)
	})
}

func TestExpiryBoundaryPurgeAndSetClearsTTL(t *testing.T) {
	t.Run("expiry at deadline and purge counts", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		store := kvstore.NewWithClock(func() time.Time { return now })
		mustSetTTL(t, store.SetTTL, "a", "1", 5*time.Second)
		mustSetTTL(t, store.SetTTL, "b", "2", 5*time.Second)
		mustSetTTL(t, store.SetTTL, "later", "3", 20*time.Second)
		store.Set("live", "forever")

		now = now.Add(4 * time.Second)
		if purged := store.PurgeExpired(); purged != 0 {
			t.Fatalf("PurgeExpired before deadline = %d; want 0", purged)
		}
		assertValue(t, store.Get, "a", "1", true)

		now = now.Add(time.Second) // exactly at the deadline
		assertValue(t, store.Get, "a", "", false)
		assertValue(t, store.Get, "b", "", false)
		assertValue(t, store.Get, "later", "3", true)
		assertValue(t, store.Get, "live", "forever", true)
		if purged := store.PurgeExpired(); purged != 2 {
			t.Fatalf("PurgeExpired at deadline = %d; want 2", purged)
		}
		if purged := store.PurgeExpired(); purged != 0 {
			t.Fatalf("second PurgeExpired = %d; want 0", purged)
		}
	})

	t.Run("Set clears TTL", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		store := kvstore.NewWithClock(func() time.Time { return now })
		mustSetTTL(t, store.SetTTL, "k", "v1", 10*time.Second)
		now = now.Add(9 * time.Second)
		store.Set("k", "v2")
		now = now.Add(100 * time.Second)
		assertValue(t, store.Get, "k", "v2", true)
		if purged := store.PurgeExpired(); purged != 0 {
			t.Fatalf("PurgeExpired = %d; want 0 (Set cleared TTL)", purged)
		}
	})

	t.Run("SetTTL replaces deadline and Tx Set clears TTL", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		store := kvstore.NewWithClock(func() time.Time { return now })
		mustSetTTL(t, store.SetTTL, "x", "v1", 10*time.Second)
		now = now.Add(9 * time.Second)
		mustSetTTL(t, store.SetTTL, "x", "v2", 10*time.Second)
		now = now.Add(9 * time.Second) // past first deadline, before second
		assertValue(t, store.Get, "x", "v2", true)
		now = now.Add(time.Second) // exactly at second deadline
		assertValue(t, store.Get, "x", "", false)

		if err := store.Update(func(tx *kvstore.Tx) error {
			if err := tx.SetTTL("y", "v1", 10*time.Second); err != nil {
				return err
			}
			tx.Set("y", "v2") // clears the TTL staged above
			return nil
		}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		now = now.Add(100 * time.Second)
		assertValue(t, store.Get, "y", "v2", true)
	})
}

func TestRollbackAfterExpiryBoundaryAndPurge(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	store := kvstore.NewWithClock(func() time.Time { return now })
	store.Set("balance", "10")
	mustSetTTL(t, store.SetTTL, "session", "old", 10*time.Second)

	now = now.Add(10 * time.Second) // exactly at the expiry deadline

	var sessionFound bool
	err := store.Update(func(tx *kvstore.Tx) error {
		_, sessionFound = tx.Get("session")
		tx.Set("balance", "0")
		if err := tx.SetTTL("session", "rolled-back", time.Hour); err != nil {
			return err
		}
		if err := tx.SetTTL("temp", "rolled-back", time.Hour); err != nil {
			return err
		}
		return errRollback
	})
	if sessionFound {
		t.Error("expired session visible inside tx at deadline; want lazy expiry")
	}
	if !errors.Is(err, errRollback) {
		t.Fatalf("Update error = %v; want %v", err, errRollback)
	}
	assertValue(t, store.Get, "balance", "10", true)
	assertValue(t, store.Get, "session", "", false)
	assertValue(t, store.Get, "temp", "", false)

	// Only the pre-existing expired entry is reclaimable.
	if purged := store.PurgeExpired(); purged != 1 {
		t.Fatalf("PurgeExpired = %d; want 1", purged)
	}
	if purged := store.PurgeExpired(); purged != 0 {
		t.Fatalf("second PurgeExpired = %d; want 0", purged)
	}
}

func TestOneClockSampleTTLFromTxStart(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	calls := 0
	store := kvstore.NewWithClock(func() time.Time {
		calls++
		return now
	})

	var aValue string
	var aFound bool
	err := store.Update(func(tx *kvstore.Tx) error {
		// Wall-clock time passes during the callback; TTLs must still be
		// relative to the single sample taken at transaction start, and
		// expiry inside the tx is judged at that instant.
		now = now.Add(24 * time.Hour)
		if err := tx.SetTTL("a", "1", 10*time.Second); err != nil {
			return err
		}
		if err := tx.SetTTL("b", "2", 10*time.Second); err != nil {
			return err
		}
		tx.Set("c", "3")
		aValue, aFound = tx.Get("a")
		return nil
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if calls != 1 {
		t.Fatalf("clock samples during Update = %d; want exactly 1", calls)
	}
	if aValue != "1" || !aFound {
		t.Errorf("tx.Get(a) = %q, %t; want %q, true (expiry judged at tx start)", aValue, aFound, "1")
	}
	assertValue(t, store.Get, "a", "", false) // deadline was start+10s
	assertValue(t, store.Get, "b", "", false)
	assertValue(t, store.Get, "c", "3", true)
}

func TestContentionExactlyOneSpend(t *testing.T) {
	for range 10 {
		var store kvstore.Store
		store.Set("balance", "10")

		var successes, unexpected atomic.Int64
		gate := make(chan struct{})
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				<-gate
				err := store.Update(func(tx *kvstore.Tx) error {
					value, ok := tx.Get("balance")
					balance, err := strconv.Atoi(value)
					switch {
					case !ok || err != nil:
						return errRollback
					case balance < 8:
						return errInsufficient
					}
					tx.Set("balance", strconv.Itoa(balance-8))
					return nil
				})
				switch {
				case err == nil:
					successes.Add(1)
				case errors.Is(err, errInsufficient):
				default:
					unexpected.Add(1)
				}
			})
		}
		close(gate)
		wg.Wait()

		if got := unexpected.Load(); got != 0 {
			t.Fatalf("unexpected errors = %d; want 0", got)
		}
		if got := successes.Load(); got != 1 {
			t.Fatalf("successful spends = %d; want exactly 1", got)
		}
		assertValue(t, store.Get, "balance", "2", true)
	}
}

func TestConcurrentTransfersConsistentSnapshots(t *testing.T) {
	// 8 writers x 50 fixed transfers of 1 from A to B: 400 moves in all.
	// Final balances must be exactly A=100, B=900 (from 500/500), so a
	// no-op or partially lost transfer cannot pass.
	const writers = 8
	const transfersEach = 50
	const observers = 2
	const snapshotsEach = 100

	var store kvstore.Store // zero value under concurrency
	store.Set("A", "500")
	store.Set("B", "500")

	var violations, unexpected, snapshots atomic.Int64
	gate := make(chan struct{})
	var wg sync.WaitGroup

	for range observers {
		wg.Go(func() {
			<-gate
			for range snapshotsEach {
				consistent := true
				err := store.Update(func(tx *kvstore.Tx) error {
					a, aOK := tx.Get("A")
					b, bOK := tx.Get("B")
					aBalance, aErr := strconv.Atoi(a)
					bBalance, bErr := strconv.Atoi(b)
					consistent = aOK && bOK && aErr == nil && bErr == nil && aBalance+bBalance == 1000
					return nil
				})
				snapshots.Add(1)
				if err != nil || !consistent {
					violations.Add(1)
				}
			}
		})
	}

	for range writers {
		wg.Go(func() {
			<-gate
			for range transfersEach {
				err := store.Update(func(tx *kvstore.Tx) error {
					a, aOK := tx.Get("A")
					b, bOK := tx.Get("B")
					aBalance, aErr := strconv.Atoi(a)
					bBalance, bErr := strconv.Atoi(b)
					if !aOK || !bOK || aErr != nil || bErr != nil {
						return errRollback
					}
					if aBalance < 1 {
						return errInsufficient
					}
					tx.Set("A", strconv.Itoa(aBalance-1))
					tx.Set("B", strconv.Itoa(bBalance+1))
					return nil
				})
				if err != nil {
					unexpected.Add(1)
				}
			}
		})
	}

	close(gate)
	wg.Wait()

	if got := snapshots.Load(); got != observers*snapshotsEach {
		t.Fatalf("completed snapshots = %d; want %d", got, observers*snapshotsEach)
	}
	if got := violations.Load(); got != 0 {
		t.Fatalf("inconsistent snapshots = %d; want 0", got)
	}
	if got := unexpected.Load(); got != 0 {
		t.Fatalf("unexpected transfer errors = %d; want 0", got)
	}
	assertValue(t, store.Get, "A", "100", true)
	assertValue(t, store.Get, "B", "900", true)
}

func TestTxCopySharesStagedStateAndPanicsAfterReturn(t *testing.T) {
	for _, commit := range []bool{true, false} {
		name := "rollback"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			var store kvstore.Store
			store.Set("a", "old")

			var orig, copiedTx *kvstore.Tx
			err := store.Update(func(tx *kvstore.Tx) error {
				orig = tx
				copied := *tx // a copy must share the staged state
				copiedTx = &copied

				copied.Set("a", "copied")
				assertValue(t, tx.Get, "a", "copied", true)
				tx.Set("b", "via-tx")
				assertValue(t, copied.Get, "b", "via-tx", true)
				copied.Delete("b")
				assertValue(t, tx.Get, "b", "", false)

				if commit {
					return nil
				}
				return errRollback
			})
			if commit && err != nil {
				t.Fatalf("Update: %v", err)
			}
			if !commit && !errors.Is(err, errRollback) {
				t.Fatalf("Update error = %v; want %v", err, errRollback)
			}
			if commit {
				assertValue(t, store.Get, "a", "copied", true)
			} else {
				assertValue(t, store.Get, "a", "old", true)
			}
			assertValue(t, store.Get, "b", "", false)

			// Both the original and the copy are invalid after return.
			for _, tx := range []*kvstore.Tx{orig, copiedTx} {
				func() {
					defer func() {
						if recover() == nil {
							t.Error("Get after Update returned did not panic")
						}
					}()
					tx.Get("a")
				}()
			}
		})
	}
}

func TestConcurrentStoreOpsWithUpdate(t *testing.T) {
	const iterations = 50
	const workers = 4

	now := time.Unix(1_700_000_000, 0)
	store := kvstore.NewWithClock(func() time.Time { return now })
	for i := range workers {
		mustSetTTL(t, store.SetTTL, "expired-"+strconv.Itoa(i), "x", time.Hour)
	}
	now = now.Add(2 * time.Hour) // expired keys are stale; now is only read concurrently below
	store.Set("stable", "keep")

	var violations, purgedTotal atomic.Int64
	gate := make(chan struct{})
	var wg sync.WaitGroup

	for i := range workers {
		wg.Go(func() { // Update on its own key
			<-gate
			txKey := "tx-" + strconv.Itoa(i)
			for n := range iterations {
				if err := store.Update(func(tx *kvstore.Tx) error {
					tx.Set(txKey, strconv.Itoa(n))
					return nil
				}); err != nil {
					violations.Add(1)
				}
			}
		})
		wg.Go(func() { // ordinary Set/Get on its own key
			<-gate
			key := "plain-" + strconv.Itoa(i)
			for n := range iterations {
				store.Set(key, strconv.Itoa(n))
				assertValueNoError(store.Get, key, strconv.Itoa(n), &violations)
			}
		})
		wg.Go(func() { // SetTTL/Get on its own key
			<-gate
			key := "ttl-" + strconv.Itoa(i)
			for n := range iterations {
				if err := store.SetTTL(key, strconv.Itoa(n), time.Hour); err != nil {
					violations.Add(1)
				}
				assertValueNoError(store.Get, key, strconv.Itoa(n), &violations)
			}
		})
		wg.Go(func() { // Delete/Get on its own key
			<-gate
			key := "gone-" + strconv.Itoa(i)
			for range iterations {
				store.Set(key, "x")
				store.Delete(key)
				if _, ok := store.Get(key); ok {
					violations.Add(1)
				}
			}
		})
	}
	for range workers {
		wg.Go(func() { // concurrent PurgeExpired; total reclaimed is exact
			<-gate
			for range iterations {
				purgedTotal.Add(int64(store.PurgeExpired()))
			}
		})
		wg.Go(func() { // concurrent Get of a stable key
			<-gate
			for range iterations {
				assertValueNoError(store.Get, "stable", "keep", &violations)
			}
		})
	}

	close(gate)
	wg.Wait()

	if got := violations.Load(); got != 0 {
		t.Fatalf("violations = %d; want 0", got)
	}
	if got := purgedTotal.Load(); got != workers {
		t.Fatalf("total purged = %d; want %d expired keys", got, workers)
	}
	for i := range workers {
		suffix := strconv.Itoa(i)
		assertValue(t, store.Get, "tx-"+suffix, "49", true)
		assertValue(t, store.Get, "plain-"+suffix, "49", true)
		assertValue(t, store.Get, "ttl-"+suffix, "49", true)
		assertValue(t, store.Get, "gone-"+suffix, "", false)
		assertValue(t, store.Get, "expired-"+suffix, "", false)
	}
	assertValue(t, store.Get, "stable", "keep", true)
}

func assertValueNoError(get func(string) (string, bool), key, want string, violations *atomic.Int64) {
	if value, ok := get(key); value != want || !ok {
		violations.Add(1)
	}
}
