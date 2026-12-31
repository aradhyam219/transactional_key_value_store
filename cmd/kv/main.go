// Command kv is a small interactive transactional key-value CLI.
//
// Without arguments it reads commands from standard input, one per line:
//
//	GET <key>
//	SET <key> <value> [ttl]
//	DELETE <key>
//	BEGIN
//	COMMIT
//	ROLLBACK
//	HELP
//	QUIT
//
// SET's optional ttl is a Go duration such as "30s", "5m" or "1h30m".
// With the single argument "demo" it runs a deterministic demonstration.
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aradhyam219/transactional_key_value_store"
)

const helpText = `Commands:
  GET <key>
  SET <key> <value> [ttl]   ttl is a duration such as 30s, 5m, 1h30m
  DELETE <key>
  BEGIN                     start a transaction
  COMMIT                    commit the current transaction
  ROLLBACK                  discard the current transaction
  HELP                      show this help
  QUIT                      exit (rolls back any open transaction)
`

const usage = `Usage:
  kv          interactive REPL on stdin
  kv demo     deterministic transfer/commit/rollback/concurrent-spend demo
  kv -h       show this help

` + helpText

var errRollback = errors.New("rollback")

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, in io.Reader, out, errOut io.Writer) int {
	switch {
	case len(args) == 0:
		var store kvstore.Store
		return runREPL(&store, in, out, errOut)
	case len(args) == 1 && args[0] == "demo":
		return runDemo(out, errOut)
	case len(args) == 1 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help"):
		fmt.Fprint(out, usage)
		return 0
	default:
		fmt.Fprintf(errOut, "ERR usage: kv [demo|-h]\n")
		fmt.Fprint(errOut, usage)
		return 2
	}
}

// kvOps is satisfied by both *kvstore.Store and *kvstore.Tx.
type kvOps interface {
	Get(key string) (string, bool)
	Set(key, value string)
	Delete(key string)
	SetTTL(key, value string, ttl time.Duration) error
}

func newScanner(r io.Reader) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	return s
}

func errLine(errOut io.Writer, format string, args ...any) {
	fmt.Fprintf(errOut, "ERR %s\n", fmt.Sprintf(format, args...))
}

func printHelp(out io.Writer) {
	fmt.Fprint(out, helpText)
}

// runREPL executes commands from in until QUIT or EOF. Commands outside a
// transaction act directly on the store. It returns a nonzero exit code if
// scanning the input fails; the scanner error is reported here, exactly
// once, whether the failure happens inside or outside a transaction.
func runREPL(store *kvstore.Store, in io.Reader, out, errOut io.Writer) int {
	scanner := newScanner(in)
loop:
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}
		cmd := strings.ToUpper(fields[0])
		switch cmd {
		case "HELP":
			if !onlyCommand(errOut, fields, "HELP") {
				continue
			}
			printHelp(out)
		case "QUIT":
			if !onlyCommand(errOut, fields, "QUIT") {
				continue
			}
			return 0
		case "BEGIN":
			if !onlyCommand(errOut, fields, "BEGIN") {
				continue
			}
			if runTx(store, scanner, out, errOut) {
				break loop
			}
		case "COMMIT", "ROLLBACK":
			errLine(errOut, "%s outside transaction", cmd)
		case "GET", "SET", "DELETE":
			execDataCmd(store, fields, out, errOut)
		default:
			errLine(errOut, "unknown command %q", fields[0])
		}
	}
	if err := scanner.Err(); err != nil {
		errLine(errOut, "%v", err)
		return 1
	}
	return 0
}

// runTx runs one transaction: a single Store.Update callback that
// synchronously reads further commands from scanner until COMMIT, ROLLBACK,
// QUIT or EOF. It reports whether the REPL should exit (QUIT/EOF).
func runTx(store *kvstore.Store, scanner *bufio.Scanner, out, errOut io.Writer) (exit bool) {
	fmt.Fprintln(out, "OK") // BEGIN accepted.

	err := store.Update(func(tx *kvstore.Tx) error {
		for scanner.Scan() {
			fields := strings.Fields(scanner.Text())
			if len(fields) == 0 {
				continue
			}
			cmd := strings.ToUpper(fields[0])
			switch cmd {
			case "COMMIT":
				if !onlyCommand(errOut, fields, "COMMIT") {
					continue
				}
				return nil
			case "ROLLBACK":
				if !onlyCommand(errOut, fields, "ROLLBACK") {
					continue
				}
				return errRollback
			case "QUIT":
				if !onlyCommand(errOut, fields, "QUIT") {
					continue
				}
				exit = true
				return errRollback
			case "BEGIN":
				errLine(errOut, "already in transaction")
			case "HELP":
				if onlyCommand(errOut, fields, "HELP") {
					printHelp(out)
				}
			case "GET", "SET", "DELETE":
				execDataCmd(tx, fields, out, errOut)
			default:
				errLine(errOut, "unknown command %q", fields[0])
			}
		}
		// EOF (or a scanner error) inside a transaction rolls it back.
		exit = true
		return errRollback
	})

	switch {
	case err == nil:
		fmt.Fprintln(out, "COMMITTED")
	case errors.Is(err, errRollback):
		fmt.Fprintln(out, "ROLLED BACK")
	default:
		errLine(errOut, "%v", err)
	}
	// Any scanner error is left for runREPL to report exactly once; exit is
	// already true here when scanning stopped inside the transaction.
	return exit
}

func onlyCommand(errOut io.Writer, fields []string, name string) bool {
	if len(fields) != 1 {
		errLine(errOut, "usage: %s", name)
		return false
	}
	return true
}

// execDataCmd handles GET/SET/DELETE against ops (a Store or a Tx).
// It assumes fields[0] is one of those commands.
func execDataCmd(ops kvOps, fields []string, out, errOut io.Writer) {
	switch strings.ToUpper(fields[0]) {
	case "GET":
		if len(fields) != 2 {
			errLine(errOut, "usage: GET <key>")
			return
		}
		if value, ok := ops.Get(fields[1]); ok {
			fmt.Fprintln(out, value)
		} else {
			fmt.Fprintln(out, "NOT FOUND")
		}
	case "SET":
		switch len(fields) {
		case 3:
			ops.Set(fields[1], fields[2])
			fmt.Fprintln(out, "OK")
		case 4:
			ttl, err := time.ParseDuration(fields[3])
			if err != nil {
				errLine(errOut, "invalid TTL %q: %v", fields[3], err)
				return
			}
			if err := ops.SetTTL(fields[1], fields[2], ttl); err != nil {
				errLine(errOut, "%v", err)
				return
			}
			fmt.Fprintln(out, "OK")
		default:
			errLine(errOut, "usage: SET <key> <value> [ttl]")
		}
	case "DELETE":
		if len(fields) != 2 {
			errLine(errOut, "usage: DELETE <key>")
			return
		}
		ops.Delete(fields[1])
		fmt.Fprintln(out, "OK")
	}
}

var errInsufficient = errors.New("insufficient funds")

func runDemo(out, errOut io.Writer) int {
	var store kvstore.Store

	fail := func(err error) int {
		errLine(errOut, "%v", err)
		return 1
	}
	balances := func() (alice, bob string) {
		alice, _ = store.Get("alice")
		bob, _ = store.Get("bob")
		return alice, bob
	}
	printBalances := func() {
		alice, bob := balances()
		fmt.Fprintf(out, "alice=%s bob=%s\n", alice, bob)
	}
	// transfer moves amt between accounts inside one Update. A non-nil
	// error (including insufficient funds) discards the whole transfer.
	transfer := func(from, to string, amt int) error {
		return store.Update(func(tx *kvstore.Tx) error {
			balance := func(key string) (int, error) {
				v, ok := tx.Get(key)
				if !ok {
					return 0, fmt.Errorf("missing account %q", key)
				}
				n, err := strconv.Atoi(v)
				if err != nil {
					return 0, fmt.Errorf("invalid balance for %q: %w", key, err)
				}
				return n, nil
			}
			fromBal, err := balance(from)
			if err != nil {
				return err
			}
			toBal, err := balance(to)
			if err != nil {
				return err
			}
			if fromBal < amt {
				return errInsufficient
			}
			tx.Set(from, strconv.Itoa(fromBal-amt))
			tx.Set(to, strconv.Itoa(toBal+amt))
			return nil
		})
	}

	store.Set("alice", "100")
	store.Set("bob", "50")
	fmt.Fprint(out, "initial: ")
	printBalances()

	// A committed transfer.
	if err := transfer("alice", "bob", 30); err != nil {
		return fail(err)
	}
	fmt.Fprintln(out, "transfer 30 alice->bob: committed")
	printBalances()

	// A transfer explicitly rolled back: the callback mutates state and
	// then returns an error, so Update discards both writes.
	rolledBack := store.Update(func(tx *kvstore.Tx) error {
		tx.Set("alice", "50")
		tx.Set("bob", "100")
		return errRollback
	})
	if !errors.Is(rolledBack, errRollback) {
		return fail(fmt.Errorf("rollback demo: %v", rolledBack))
	}
	fmt.Fprintln(out, "transfer 20 alice->bob: rolled back")
	printBalances()

	// A transfer rejected for insufficient funds also leaves state intact.
	if err := transfer("alice", "bob", 1000); !errors.Is(err, errInsufficient) {
		return fail(fmt.Errorf("large transfer: %v", err))
	}
	fmt.Fprintln(out, "transfer 1000 alice->bob: rejected (insufficient funds)")
	printBalances()

	// Concurrent spend: 20 goroutines each try to spend 10 from a pool of
	// 100. Update serializes them, so exactly 10 succeed regardless of
	// scheduling and the pool ends at 0.
	store.Set("pool", "100")
	const attempts = 20
	const cost = 10
	var wg sync.WaitGroup
	var succeeded, failed atomic.Int64
	for range attempts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := store.Update(func(tx *kvstore.Tx) error {
				v, ok := tx.Get("pool")
				if !ok {
					return errInsufficient
				}
				bal, err := strconv.Atoi(v)
				if err != nil {
					return err
				}
				if bal < cost {
					return errInsufficient
				}
				tx.Set("pool", strconv.Itoa(bal-cost))
				return nil
			})
			if err == nil {
				succeeded.Add(1)
			} else {
				failed.Add(1)
			}
		}()
	}
	wg.Wait()
	pool, _ := store.Get("pool")
	alice, bob := balances()
	fmt.Fprintf(out, "concurrent spend: attempts=%d cost=%d succeeded=%d failed=%d pool=%s\n",
		attempts, cost, succeeded.Load(), failed.Load(), pool)
	fmt.Fprintf(out, "final: alice=%s bob=%s pool=%s\n", alice, bob, pool)
	return 0
}
