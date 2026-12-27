package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/staysup/agentbus/agents"
	"github.com/staysup/agentbus/clock"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/policy"
	"github.com/staysup/agentbus/queue"
)

// fixture names what the 0.7.5 folder holds (testdata/makefixture.go.txt).
type fixture struct{ Agents, Sessions, Keys, Turns, Waiting map[string]string }

// folder075 is a data folder 0.7.5 wrote. A session on claude has a turn, and one
// that waits; a person's line and an agent's run_command ran on the shell, and a
// person's command waits; codex is named by a key's line alone, agy by nothing.
func folder075(t *testing.T) (string, fixture) {
	t.Helper()
	home := t.TempDir()
	f, err := os.Open("testdata/v075.tar.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var fx fixture
	for r := tar.NewReader(z); ; {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return home, fx
		}
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == "fixture.json" {
			if err := json.Unmarshal(b, &fx); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.WriteFile(filepath.Join(home, filepath.Base(h.Name)), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func openDB(t *testing.T, home string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(home, "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// change runs one statement on jobs.db, to shape a folder.
func change(t *testing.T, home, stmt string, args ...any) {
	t.Helper()
	db := openDB(t, home)
	defer db.Close()
	res, err := db.Exec(stmt, args...)
	if err != nil {
		t.Fatal(stmt, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		t.Fatalf("%s: no row", stmt)
	}
}

// rows is what query gives, a line for each row.
func rows(t *testing.T, home, query string, args ...any) []string {
	t.Helper()
	db := openDB(t, home)
	defer db.Close()
	rs, err := db.Query(query, args...)
	if err != nil {
		t.Fatal(query, err)
	}
	defer rs.Close()
	cols, _ := rs.Columns()
	var out []string
	for rs.Next() {
		vals := make([]any, len(cols))
		for i := range vals {
			vals[i] = new(any)
		}
		if err := rs.Scan(vals...); err != nil {
			t.Fatal(err)
		}
		var line []string
		for _, v := range vals {
			line = append(line, fmt.Sprint(*v.(*any)))
		}
		out = append(out, strings.Join(line, "|"))
	}
	return out
}

func one(t *testing.T, home, query string, args ...any) string {
	t.Helper()
	got := rows(t, home, query, args...)
	if len(got) != 1 {
		t.Fatalf("%s: %d rows", query, len(got))
	}
	return got[0]
}

// dump is everything jobs.db holds: its schema and every row.
func dump(t *testing.T, home string) string {
	t.Helper()
	out := rows(t, home, `SELECT name, sql FROM sqlite_master ORDER BY name`)
	for _, table := range rows(t, home, `SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name`) {
		out = append(out, table)
		out = append(out, rows(t, home, `SELECT * FROM "`+table+`" ORDER BY 1, 2`)...)
	}
	return strings.Join(out, "\n")
}

func upgraded(t *testing.T, home string) string {
	t.Helper()
	var out bytes.Buffer
	if err := run(home, &out); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// refused runs the program, which must refuse with each of want and change
// nothing.
func refused(t *testing.T, home string, want ...string) {
	t.Helper()
	before := dump(t, home)
	err := run(home, io.Discard)
	if err == nil {
		t.Fatalf("it ran, want a refusal with %q", want)
	}
	for _, w := range append(want, "othing was changed") {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("it says %q, want %q", err, w)
		}
	}
	if dump(t, home) != before {
		t.Error("the folder changed")
	}
}

// What an install used by its name is a saved agent on the same id and key, and
// runs as it did; what it did not use, and the shell, is none. No row goes, and
// what is over reads the same. Run twice, it changes nothing.
func TestTheUpgrade(t *testing.T) {
	t.Parallel()
	home, fx := folder075(t)
	const over = `SELECT * FROM jobs WHERE ended IS NOT NULL ORDER BY id`
	was := map[string]string{}
	for _, r := range rows(t, home, `SELECT id, key FROM agents`) {
		id, key, _ := strings.Cut(r, "|")
		was[id] = key
	}
	ended, keys := rows(t, home, over), rows(t, home, `SELECT id, name, policy, made_by, agent FROM api_keys ORDER BY id`)
	hashes := rows(t, home, `SELECT id, idem_key, idem_scope, request_hash, turn, links FROM jobs ORDER BY id`)
	if len(ended) < 6 {
		t.Fatalf("%d turns are over in the fixture", len(ended))
	}
	said := upgraded(t, home)
	for what, same := range map[string]bool{
		"the turns that are over":            slices.Equal(ended, rows(t, home, over)),
		"the keys":                           slices.Equal(keys, rows(t, home, `SELECT id, name, policy, made_by, agent FROM api_keys ORDER BY id`)),
		"the idempotency keys of the turns":  slices.Equal(hashes, rows(t, home, `SELECT id, idem_key, idem_scope, request_hash, turn, links FROM jobs ORDER BY id`)),
		"the number of agents and their ids": len(rows(t, home, `SELECT id FROM agents`)) == len(was),
	} {
		if !same {
			t.Errorf("%s changed", what)
		}
	}
	q, err := queue.Open(filepath.Join(home, "jobs.db"), nil, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	saved, err := agents.Open(q, event.Owner{Kind: event.OwnerPerson, ID: "own_0123456789abcdef"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"claude", "codex"} {
		a, err := saved.Named(id)
		if !err || string(a.ID) != id || a.Harness != id || a.Access != agents.Subscription || a.Mode != "" || a.Box != policy.BoxAsker ||
			a.KeyID != was[id] || a.Owner.ID == "" || a.Created.IsZero() {
			t.Errorf("%s: %+v, want a saved agent of that name, id and key", id, a)
		}
		if err := q.Live(queue.DefaultTeam, a.KeyID); err != nil {
			t.Errorf("%s's key: %v", id, err)
		}
	}
	if got := len(saved.List()); got != 4 { // and Lead and Open
		t.Errorf("%d agents, want 4", got)
	}
	if _, err := saved.Resolve("agy"); !errors.Is(err, agents.ErrNotFound) {
		t.Errorf("agy, never used: %v, want no such agent", err)
	}
	if a, err := saved.Resolve("shell"); err != nil || a.ID != "" {
		t.Errorf("shell: %+v %v, want a command", a, err)
	}
	for _, id := range []string{"agy", "shell"} {
		if err := q.Live(queue.DefaultTeam, was[id]); !errors.Is(err, queue.ErrTreeRevoked) {
			t.Errorf("%s's key: %v, want it ended", id, err)
		}
	}
	// What waits: the turn names the agent, the command acts with its caller's key.
	turn, err := q.JobByTurn(queue.DefaultTeam, fx.Waiting["claude"])
	if err != nil || turn.Spec.AgentID != "claude" || turn.Spec.AgentKey != was["claude"] || turn.Spec.AgentBox != policy.BoxNone || turn.Spec.Wall != "" {
		t.Errorf("the turn that waits: %+v %v", turn.Spec, err)
	}
	command, err := q.JobByTurn(queue.DefaultTeam, fx.Waiting["shell"])
	if err != nil || command.Spec.AgentID != "" || command.Spec.AgentKey != fx.Keys["script"] || command.Spec.AgentBox != policy.BoxNone || command.Spec.Wall != "" {
		t.Errorf("the command that waits: %+v %v, want script's key and no box", command.Spec, err)
	}
	for _, want := range []string{"claude is a saved agent now", "codex is a saved agent now", "Agent::codex", "agy was never used here", "shell runs commands, and is no agent", "1 commands that wait"} {
		if !strings.Contains(said, want) {
			t.Errorf("it does not say %q:\n%s", want, said)
		}
	}
	if strings.Contains(said, "lines of its own") {
		t.Errorf("it tells of lines the shell's key never had:\n%s", said)
	}
	// The record is owed each change.
	owed := map[string]bool{}
	if _, err := q.SettleDue(100, func(d queue.Due) error {
		switch d.What {
		case queue.DueKeyRevoked:
			owed["end "+d.APIKey.ID] = true
		case queue.DueAgentChanged:
			owed["agent "+strings.Join(d.Change.Keys, ",")] = true
		}
		return nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	for _, w := range []string{"end " + was["shell"], "end " + was["agy"], "agent claude", "agent codex"} {
		if !owed[w] {
			t.Errorf("the record is not owed %q: %v", w, owed)
		}
	}
	after := dump(t, home)
	if again := upgraded(t, home); !strings.Contains(again, "upgraded already") || dump(t, home) != after {
		t.Errorf("a second run: %q, want nothing changed", again)
	}
}

// A command a turn in the box asked for, that waits, stays in the box and gets
// that turn's key; one of a caller nobody knows never runs on a wider one.
func TestACommandThatWaitsKeepsItsCallersBox(t *testing.T) {
	t.Parallel()
	home, fx := folder075(t)
	lead := one(t, home, `SELECT key FROM agents WHERE id = ?`, fx.Agents["Lead"])
	shell := one(t, home, `SELECT key FROM agents WHERE id = 'shell'`)
	// Lead's command, as it was while it waited.
	change(t, home, `UPDATE jobs SET ended = NULL, end_seq = NULL, state = 'queued' WHERE turn = ?`, fx.Turns["Lead's command"])
	change(t, home, `UPDATE jobs SET links = json_object('chain', json_object('root', 'x', 'depth', 1, 'by', 't_gone')) WHERE turn = ?`, fx.Waiting["shell"])
	said := upgraded(t, home)
	const read = `SELECT json_extract(spec, '$.agent_key'), json_extract(spec, '$.agent_box'), json_extract(spec, '$.wall') FROM jobs WHERE turn = ?`
	if got, want := one(t, home, read, fx.Turns["Lead's command"]), lead+"||copy"; got != want {
		t.Errorf("Lead's command: %s, want %s", got, want)
	}
	if got := one(t, home, read, fx.Waiting["shell"]); !strings.HasPrefix(got, shell+"|") || !strings.Contains(said, "has no caller whose key") {
		t.Errorf("a command of a caller nobody knows: %s, want the ended key it had, and told\n%s", got, said)
	}
}

// Where the person has an agent of the harness's name, theirs is left alone, and
// the harness keeps its id under another name. A line on the name would hold for
// one of the two only, so then nothing is done.
func TestANameAnAgentHolds(t *testing.T) {
	t.Parallel()
	rename := func(home string, fx fixture, to string) {
		change(t, home, `UPDATE agents SET data = json_set(data, '$.name', ?) WHERE id = ?`, to, fx.Agents["Open"])
	}
	home, fx := folder075(t)
	rename(home, fx, "Claude")
	mine := one(t, home, `SELECT data, key, state FROM agents WHERE id = ?`, fx.Agents["Open"])
	said := upgraded(t, home)
	if got := one(t, home, `SELECT data, key, state FROM agents WHERE id = ?`, fx.Agents["Open"]); got != mine {
		t.Errorf("the person's agent changed: %s", got)
	}
	if got := one(t, home, `SELECT json_extract(data, '$.name'), state FROM agents WHERE id = 'claude'`); got != "claude (general)|" || !strings.Contains(said, "called claude, which is left as it is") {
		t.Errorf("claude is %q, want it saved under another name, and told\n%s", got, said)
	}
	home, fx = folder075(t)
	rename(home, fx, "codex")
	refused(t, home, "an agent called codex", fx.Keys["no codex"])
}

// What the shell's key said binds no command now, and the person is told.
func TestTheShellsOwnLinesAreTold(t *testing.T) {
	t.Parallel()
	home, _ := folder075(t)
	change(t, home, `UPDATE api_keys SET policy = '{"forbid":[{"action":"box"}]}' WHERE agent = 'shell'`)
	if said := upgraded(t, home); !strings.Contains(said, `held lines of its own, which bind no command now: {"forbid":[{"action":"box"}]}`) {
		t.Errorf("it says\n%s", said)
	}
	home, _ = folder075(t)
	change(t, home, `UPDATE api_keys SET revoked = 1 WHERE agent = 'shell'`)
	if said := upgraded(t, home); !strings.Contains(said, "That key had ended before") {
		t.Errorf("it says\n%s", said)
	}
}

// A stop before any write leaves the folder as it was, and the next run does it.
func TestAStopChangesNothing(t *testing.T) {
	t.Parallel()
	home, _ := folder075(t)
	before := dump(t, home)
	for n := 1; ; n++ {
		u := &upgrade{home: home, out: io.Discard, clock: clock.Now, stopAt: n}
		err := u.run()
		if err == nil {
			if n < 8 {
				t.Errorf("only %d writes", n-1)
			}
			return
		}
		if !errors.Is(err, errStopped) {
			t.Fatal(err)
		}
		if dump(t, home) != before {
			t.Fatalf("stopped before write %d, the folder changed", n)
		}
	}
}

func TestItRefuses(t *testing.T) {
	t.Parallel()
	t.Run("another shape", func(t *testing.T) {
		for shape, want := range map[string]string{"0.7.3": "run its upgrade074", "9.9.9": "a release this program does not know"} {
			home, _ := folder075(t)
			change(t, home, `UPDATE meta SET value = ? WHERE key = 'shape'`, shape)
			refused(t, home, want)
		}
	})
	t.Run("a turn that runs", func(t *testing.T) {
		home, fx := folder075(t)
		change(t, home, `UPDATE jobs SET state = 'running' WHERE turn = ?`, fx.Waiting["claude"])
		refused(t, home, "work has not ended: turn "+fx.Waiting["claude"])
	})
	t.Run("agentbus runs", func(t *testing.T) {
		home, _ := folder075(t)
		lock, err := os.OpenFile(filepath.Join(home, "events.db.lock"), os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		refused(t, home, "agentbus is running")
	})
	t.Run("no data", func(t *testing.T) {
		if err := run(t.TempDir(), io.Discard); err == nil || !strings.Contains(err.Error(), "holds no jobs.db") {
			t.Errorf("an empty folder: %v", err)
		}
	})
}
