package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/aradhyam219/transactional_key_value_store"
)

func runScript(t *testing.T, store *kvstore.Store, script string) (stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	runREPL(store, strings.NewReader(script), &out, &errOut)
	return out.String(), errOut.String()
}

func checkStore(t *testing.T, store *kvstore.Store, key, want string, wantOK bool) {
	t.Helper()
	got, ok := store.Get(key)
	if ok != wantOK || (wantOK && got != want) {
		t.Fatalf("Get(%q) = %q, %t; want %q, %t", key, got, ok, want, wantOK)
	}
}

func TestREPLBasicScript(t *testing.T) {
	var store kvstore.Store
	stdout, stderr := runScript(t, &store, strings.Join([]string{
		"SET alice 100",
		"GET alice",
		"set bob 50", // commands are case-insensitive
		"GET bob",
		"GET missing",
		"DELETE alice",
		"GET alice",
		"",
		"QUIT",
		"GET bob", // never processed
	}, "\n"))
	if stderr != "" {
		t.Fatalf("stderr = %q; want empty", stderr)
	}
	want := "OK\n100\nOK\n50\nNOT FOUND\nOK\nNOT FOUND\n"
	if stdout != want {
		t.Fatalf("stdout = %q; want %q", stdout, want)
	}
	checkStore(t, &store, "bob", "50", true)
}

func TestREPLMalformedAndErrors(t *testing.T) {
	var store kvstore.Store
	stdout, stderr := runScript(t, &store, strings.Join([]string{
		"SET onlykey",
		"SET k v extra", // "extra" is not a duration
		"SET k v 0s",    // TTL must be positive; leaves k unchanged
		"SET k v -5s",
		"GET",
		"GET a b",
		"DELETE",
		"BOGUS x",
		"COMMIT",
		"ROLLBACK",
		"SET k good",
		"GET k",
		"QUIT extra", // malformed, does not quit
		"SET k2 v2",
		"QUIT",
	}, "\n")+"\n")

	if !strings.Contains(stdout, "good\n") {
		t.Fatalf("stdout = %q; want it to contain the surviving value", stdout)
	}
	for _, wantErr := range []string{
		"ERR ", "invalid TTL", "usage: GET", "unknown command",
		"COMMIT outside transaction", "ROLLBACK outside transaction",
	} {
		if !strings.Contains(stderr, wantErr) {
			t.Fatalf("stderr = %q; want substring %q", stderr, wantErr)
		}
	}
	if n := strings.Count(stderr, "ERR "); n < 9 {
		t.Fatalf("stderr has %d ERR lines; want at least 9: %q", n, stderr)
	}
	checkStore(t, &store, "k", "good", true)
	checkStore(t, &store, "k2", "v2", true)
}

func TestREPLSetWithTTL(t *testing.T) {
	var store kvstore.Store
	stdout, stderr := runScript(t, &store, "SET temp v 1h\nGET temp\nSET perm p\nGET perm\n")
	if stderr != "" {
		t.Fatalf("stderr = %q; want empty", stderr)
	}
	if stdout != "OK\nv\nOK\np\n" {
		t.Fatalf("stdout = %q", stdout)
	}
	checkStore(t, &store, "temp", "v", true)

	// A plain SET clears any TTL.
	stdout, _ = runScript(t, &store, "SET temp plain\nGET temp\n")
	if stdout != "OK\nplain\n" {
		t.Fatalf("stdout = %q", stdout)
	}
}

func TestREPLTransactionCommitReadsOwnWrites(t *testing.T) {
	var store kvstore.Store
	store.Set("alice", "100")
	stdout, stderr := runScript(t, &store, strings.Join([]string{
		"BEGIN",
		"SET alice 70",
		"GET alice", // read-your-own-writes inside the transaction
		"SET bob 80",
		"COMMIT",
		"GET alice",
		"GET bob",
	}, "\n")+"\n")
	if stderr != "" {
		t.Fatalf("stderr = %q; want empty", stderr)
	}
	want := "OK\nOK\n70\nOK\nCOMMITTED\n70\n80\n"
	if stdout != want {
		t.Fatalf("stdout = %q; want %q", stdout, want)
	}
	checkStore(t, &store, "alice", "70", true)
	checkStore(t, &store, "bob", "80", true)
}

func TestREPLTransactionRollback(t *testing.T) {
	var store kvstore.Store
	store.Set("alice", "100")
	stdout, stderr := runScript(t, &store, strings.Join([]string{
		"BEGIN",
		"SET alice 1",
		"DELETE alice",
		"GET alice",
		"ROLLBACK",
		"GET alice",
	}, "\n")+"\n")
	if stderr != "" {
		t.Fatalf("stderr = %q; want empty", stderr)
	}
	want := "OK\nOK\nOK\nNOT FOUND\nROLLED BACK\n100\n"
	if stdout != want {
		t.Fatalf("stdout = %q; want %q", stdout, want)
	}
	checkStore(t, &store, "alice", "100", true)
}

func TestREPLTransactionErrorsStayInTransaction(t *testing.T) {
	var store kvstore.Store
	stdout, stderr := runScript(t, &store, strings.Join([]string{
		"BEGIN",
		"BEGIN", // nested: error, transaction continues
		"SET k",
		"BOGUS",
		"SET k v",
		"COMMIT extra", // malformed: error, transaction continues
		"COMMIT",
		"GET k",
	}, "\n")+"\n")
	if !strings.Contains(stdout, "COMMITTED\nv\n") {
		t.Fatalf("stdout = %q; want a commit followed by the value", stdout)
	}
	for _, wantErr := range []string{
		"ERR already in transaction", "ERR usage: SET", "ERR unknown command", "ERR usage: COMMIT",
	} {
		if !strings.Contains(stderr, wantErr) {
			t.Fatalf("stderr = %q; want substring %q", stderr, wantErr)
		}
	}
	checkStore(t, &store, "k", "v", true)
}

func TestREPLEOFRollsBack(t *testing.T) {
	var store kvstore.Store
	store.Set("alice", "100")
	// No COMMIT before EOF: the open transaction must be discarded.
	stdout, stderr := runScript(t, &store, "BEGIN\nSET alice 1\n")
	if stderr != "" {
		t.Fatalf("stderr = %q; want empty", stderr)
	}
	if want := "OK\nOK\nROLLED BACK\n"; stdout != want {
		t.Fatalf("stdout = %q; want %q", stdout, want)
	}
	checkStore(t, &store, "alice", "100", true)
}

func TestREPLQuitInsideTransactionRollsBack(t *testing.T) {
	var store kvstore.Store
	store.Set("alice", "100")
	stdout, _ := runScript(t, &store, "BEGIN\nSET alice 1\nQUIT\nSET alice 2\n")
	if want := "OK\nOK\nROLLED BACK\n"; stdout != want {
		t.Fatalf("stdout = %q; want %q", stdout, want)
	}
	checkStore(t, &store, "alice", "100", true)
}

func TestREPLScannerErrorRollsBackReportsOnceAndFails(t *testing.T) {
	// One byte over the scanner's maximum token size.
	oversized := strings.Repeat("x", 1024*1024+1) + "\n"

	// Inside a transaction: the pending write is rolled back, the scanner
	// error is reported exactly once, and the exit code is nonzero.
	var store kvstore.Store
	store.Set("alice", "100")
	var out, errOut bytes.Buffer
	code := runREPL(&store, strings.NewReader("BEGIN\nSET alice 1\n"+oversized), &out, &errOut)
	if code == 0 {
		t.Fatal("runREPL with oversized line in transaction = 0; want nonzero")
	}
	if n := strings.Count(errOut.String(), "ERR "); n != 1 {
		t.Fatalf("stderr = %q; want exactly one ERR line", errOut.String())
	}
	if !strings.Contains(errOut.String(), "token too long") {
		t.Fatalf("stderr = %q; want a token-too-long error", errOut.String())
	}
	if want := "OK\nOK\nROLLED BACK\n"; out.String() != want {
		t.Fatalf("stdout = %q; want %q", out.String(), want)
	}
	checkStore(t, &store, "alice", "100", true)

	// Outside a transaction the same failure is also reported once and
	// yields a nonzero exit code.
	var store2 kvstore.Store
	var out2, errOut2 bytes.Buffer
	if code := runREPL(&store2, strings.NewReader(oversized), &out2, &errOut2); code == 0 {
		t.Fatal("runREPL with oversized line = 0; want nonzero")
	}
	if n := strings.Count(errOut2.String(), "ERR "); n != 1 {
		t.Fatalf("stderr = %q; want exactly one ERR line", errOut2.String())
	}
	if out2.Len() != 0 {
		t.Fatalf("stdout = %q; want empty", out2.String())
	}
}

func TestREPLHelp(t *testing.T) {
	var store kvstore.Store
	stdout, stderr := runScript(t, &store, "HELP\n")
	if stderr != "" {
		t.Fatalf("stderr = %q; want empty", stderr)
	}
	for _, want := range []string{"GET <key>", "SET <key> <value> [ttl]", "DELETE <key>", "BEGIN", "COMMIT", "ROLLBACK", "QUIT"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("help output %q missing %q", stdout, want)
		}
	}
}

func TestRunRejectsUnknownArgs(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"wat"}, strings.NewReader(""), &out, &errOut); code != 2 {
		t.Fatalf("run(wat) = %d; want 2", code)
	}
	if !strings.Contains(errOut.String(), "ERR usage:") {
		t.Fatalf("stderr = %q; want a usage error", errOut.String())
	}
}

func TestDemoIsDeterministic(t *testing.T) {
	runOnce := func() string {
		var out, errOut bytes.Buffer
		if code := runDemo(&out, &errOut); code != 0 {
			t.Fatalf("runDemo = %d, stderr %q", code, errOut.String())
		}
		if errOut.Len() != 0 {
			t.Fatalf("demo stderr = %q; want empty", errOut.String())
		}
		return out.String()
	}
	first := runOnce()
	if second := runOnce(); second != first {
		t.Fatalf("demo is not deterministic:\nfirst:\n%s\nsecond:\n%s", first, second)
	}
	for _, want := range []string{
		"initial: alice=100 bob=50",
		"transfer 30 alice->bob: committed",
		"alice=70 bob=80",
		"transfer 20 alice->bob: rolled back",
		"transfer 1000 alice->bob: rejected (insufficient funds)",
		"concurrent spend: attempts=20 cost=10 succeeded=10 failed=10 pool=0",
		"final: alice=70 bob=80 pool=0",
	} {
		if !strings.Contains(first, want) {
			t.Fatalf("demo output missing %q:\n%s", want, first)
		}
	}
}
