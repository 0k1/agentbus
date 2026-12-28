package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staysup/agentbus/agentrow"
	"github.com/staysup/agentbus/policy"
)

// treeJob makes a turn job with links, as the API makes the person's and an
// agent's.
func treeJob(t *testing.T, q *Queue, l Links) Job {
	t.Helper()
	j, _, err := q.Create(DefaultTeam, KindTurn, "", Spec{Harness: "claude", AgentID: "claude", AgentBox: "asker", Folder: "/x", Prompt: "hi"}, l)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// A revoke marks one key. It and every key below it are refused from their
// next use, at any depth, and nothing else changes: turns that run or wait are
// left as they are. A key made by a turn is below that turn's agent's key.
func TestRevokeOnlyMarksTheKey(t *testing.T) {
	q := keysQueue(t)
	now := time.Unix(1_800_000_000, 0)
	mk := func(name, madeBy string) Key {
		t.Helper()
		k, _, err := q.CreateKey(DefaultTeam, name, false, policy.Spec{}, madeBy, "h-"+name, now)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	top := mk("top", "")
	other := mk("other", "")
	below := mk("below", top.ID)
	deeper := mk("deeper", below.ID)
	started := treeJob(t, q, Links{KeyID: top.ID, KeyName: top.Name})
	asked := treeJob(t, q, Links{Chain: &Chain{Root: "s_root", Depth: 1, By: started.Turn, BySession: "s_root"}})
	byTurn := mk("by turn", asked.Turn)
	if byTurn.MadeBy != asked.Spec.AgentKey || !strings.HasPrefix(byTurn.MadeBy, "key_") {
		t.Errorf("a key a turn made is made by %q, want its agent's key %q", byTurn.MadeBy, asked.Spec.AgentKey)
	}
	k, err := q.RevokeKey(DefaultTeam, top.ID)
	if err != nil || k.ID != top.ID {
		t.Fatalf("revoke: %+v %v", k, err)
	}
	for _, k := range []Key{top, below, deeper} {
		if _, err := q.KeyByHash("h-" + k.Name); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s after the revoke: %v, want refused", k.Name, err)
		}
	}
	for _, k := range []Key{other, byTurn} {
		if _, err := q.KeyByHash("h-" + k.Name); err != nil {
			t.Errorf("%s, not below it: %v, want it to work", k.Name, err)
		}
	}
	var marked int
	if err := q.db.QueryRow(`SELECT COUNT(*) FROM api_keys WHERE revoked IS NOT NULL`).Scan(&marked); err != nil || marked != 1 {
		t.Errorf("keys marked revoked: %d %v, want the one", marked, err)
	}
	for _, j := range []Job{started, asked} {
		if got := get(t, q, j.ID); got.Ended != nil || got.CancelRequested {
			t.Errorf("the revoke touched job %s: %s", j.ID, got.State)
		}
	}
	if _, err := q.RevokeKey(DefaultTeam, top.ID); err != ErrNotFound {
		t.Errorf("a second revoke: %v, want ErrNotFound", err)
	}
}

// The key that asked is checked once, as the ask is made: a turn it asked for
// before goes on as if it still worked. That turn asks for more, hears back and
// is continued, since it acts with its agent's key. New work the ended key itself
// asks for is refused, and so is a delivery of an on it made.
func TestOnlyTheKeyThatMakesTheAskIsChecked(t *testing.T) {
	q := keysQueue(t)
	now := time.Unix(1_800_000_000, 0)
	k, _, err := q.CreateKey(DefaultTeam, "leaked", false, policy.Spec{}, "", "h-leaked", now)
	if err != nil {
		t.Fatal(err)
	}
	parent := treeJob(t, q, Links{KeyID: k.ID, KeyName: k.Name})
	builder := treeJob(t, q, Links{Chain: &Chain{Root: "s_root", Depth: 1, By: parent.Turn, BySession: "s_root"}})
	if _, err := q.RevokeKey(DefaultTeam, k.ID); err != nil {
		t.Fatal(err)
	}
	spec := Spec{Harness: "claude", AgentID: "claude", AgentBox: "asker", Folder: "/x", Prompt: "the result"}
	for name, l := range map[string]Links{
		"its own ask":                      {KeyID: k.ID, KeyName: k.Name},
		"a delivery of an on the key made": {ResultOf: &ResultOf{Job: "job_other", Turn: "t_other"}, MadeBy: k.ID},
	} {
		if _, _, err := q.Create(DefaultTeam, KindTurn, "", spec, l); !errors.Is(err, ErrTreeRevoked) {
			t.Errorf("%s: %v, want ErrTreeRevoked", name, err)
		}
	}
	for name, l := range map[string]Links{
		"its turn's ask":                    {Chain: &Chain{Root: "s_root", Depth: 1, By: parent.Turn}},
		"its turn's turn's ask":             {Chain: &Chain{Root: "s_root", Depth: 2, By: builder.Turn}},
		"a delivery of an on the turn made": {ResultOf: &ResultOf{Job: builder.ID, Turn: builder.Turn}, Chain: &Chain{Root: "s_root", Depth: 1, By: parent.Turn}, MadeBy: parent.Turn},
	} {
		j, _, err := q.Create(DefaultTeam, KindTurn, "", spec, l)
		if err != nil || j.Links.KeyID != k.ID {
			t.Errorf("%s: key %q, %v; want it made, the record still naming %s", name, j.Links.KeyID, err, k.ID)
		}
	}
	// With the agent's key ended, each of those is refused.
	if _, err := q.RevokeKey(DefaultTeam, parent.Spec.AgentKey); err != nil {
		t.Fatal(err)
	}
	spec.Harness = "codex" // an agent whose own key works
	for name, l := range map[string]Links{
		"an ask":                      {Chain: &Chain{Root: "s_root", Depth: 1, By: parent.Turn}},
		"a delivery of an on it made": {ResultOf: &ResultOf{Job: builder.ID, Turn: builder.Turn}, MadeBy: parent.Turn},
	} {
		if _, _, err := q.Create(DefaultTeam, KindTurn, "", spec, l); !errors.Is(err, ErrTreeRevoked) {
			t.Errorf("%s of an agent whose key ended: %v, want ErrTreeRevoked", name, err)
		}
	}
}

// A turn whose vendor could not be reached is continued though the key that
// asked for it has ended, and not once its agent's key has.
func TestAContinueNeedsTheAgentsKeyOnly(t *testing.T) {
	for _, c := range []struct {
		name  string
		agent bool
		want  int
	}{{"the key that asked ended", false, 1}, {"the agent's key ended", true, 0}} {
		t.Run(c.name, func(t *testing.T) {
			q, _ := open(t)
			r := runner(t, q, 1)
			k, _, err := q.CreateKey(DefaultTeam, "asked", false, policy.Spec{}, "", "h-asked", time.Now())
			if err != nil {
				t.Fatal(err)
			}
			j := treeJob(t, q, Links{KeyID: k.ID, KeyName: k.Name})
			_, a := take(t, q, r)
			if _, _, err := q.Start(r.ID, a.ID, a.Number, lease); err != nil {
				t.Fatal(err)
			}
			ends := k.ID
			if c.agent {
				ends = j.Spec.AgentKey
			}
			if _, err := q.RevokeKey(DefaultTeam, ends); err != nil {
				t.Fatal(err)
			}
			if _, err := q.End(r.ID, a.ID, a.Number, firstEnd(j, Finish{Status: Failed, Reason: ReasonAgent, Unreached: true})); err != nil {
				t.Fatal(err)
			}
			if w, err := q.Waiting(DefaultTeam); err != nil || len(w) != c.want {
				t.Errorf("%d turns wait (%v), want %d", len(w), err, c.want)
			}
		})
	}
}

// What a cockpit sign-in makes is made by the key that made the sign-in, so
// rotating sign-ins ends nothing: past MaxSignInKeys the oldest goes, and the
// key and the agent it made keep working.
func TestSignInRotationEndsNothingItMade(t *testing.T) {
	q := keysQueue(t)
	now := time.Unix(1_800_000_000, 0)
	var oldest Key
	for i := 0; i < MaxSignInKeys; i++ {
		k, _, err := q.CreateKey(DefaultTeam, "cockpit", true, policy.Spec{}, "", fmt.Sprintf("h-sign-%d", i), now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			oldest = k
		}
	}
	made, _, err := q.CreateKey(DefaultTeam, "made by the sign-in", false, policy.Spec{}, oldest.ID, "h-made", now)
	if err != nil || made.MadeBy != oldest.MadeBy {
		t.Fatalf("a key a sign-in made: %+v %v, want made by the sign-in's maker %s", made, err, oldest.MadeBy)
	}
	agentKey, err := q.AddAgent("a_made", []byte(`{"id":"a_made"}`), policy.Spec{}, agentrow.Change{Ref: oldest.ID, Keys: []string{"a_made"}})
	if err != nil {
		t.Fatal(err)
	}
	_, evicted, err := q.CreateKey(DefaultTeam, "cockpit", true, policy.Spec{}, "", "h-more", now.Add(time.Hour))
	if err != nil || evicted == nil || evicted.ID != oldest.ID {
		t.Fatalf("the eleventh sign-in evicted %+v, err %v; want the oldest", evicted, err)
	}
	if _, err := q.KeyByHash("h-made"); err != nil {
		t.Errorf("the key it made: %v, want it to work", err)
	}
	if err := q.Live(DefaultTeam, agentKey); err != nil {
		t.Errorf("the agent it made: %v, want it to work", err)
	}
}

// With the root revoked every key has ended, the agents' too. A sign-in made on
// the machine, with no key, is the way back in: it gets a new root, and a
// command, which acts with its caller's key, works again. The person's agent
// stays ended: what the old root made is not brought back.
func TestSignInAfterTheRootIsRevoked(t *testing.T) {
	q := keysQueue(t)
	now := time.Unix(1_800_000_000, 0)
	root, err := rootOf(q.db, DefaultTeam)
	if err != nil || root == "" {
		t.Fatalf("the root: %q %v", root, err)
	}
	if _, err := q.RevokeKey(DefaultTeam, root); err != nil {
		t.Fatal(err)
	}
	spec := Spec{Harness: "claude", AgentID: "claude", AgentBox: "asker", Folder: "/x", Prompt: "hi"}
	if _, _, err := q.Create(DefaultTeam, KindTurn, "", spec, Links{}); !errors.Is(err, ErrTreeRevoked) {
		t.Fatalf("a turn with every key ended: %v, want ErrTreeRevoked", err)
	}
	k, _, err := q.CreateKey(DefaultTeam, "cockpit", true, policy.Spec{}, "", "h-back", now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.KeyByHash("h-back"); err != nil || k.MadeBy == "" || k.MadeBy == root {
		t.Fatalf("the sign-in: %+v %v, want it live below a new root", k, err)
	}
	if j, _, err := q.Create(DefaultTeam, KindTurn, "", Spec{Harness: "shell", Folder: "/x", Prompt: "ls"}, Links{KeyID: k.ID}); err != nil || j.Spec.AgentKey != k.MadeBy {
		t.Errorf("a command: %+v %v, want it made with the sign-in's maker's key", j.Spec, err)
	}
	if _, _, err := q.Create(DefaultTeam, KindTurn, "", spec, Links{KeyID: k.ID}); !errors.Is(err, ErrTreeRevoked) {
		t.Errorf("a turn of the old root's agent: %v, want ErrTreeRevoked", err)
	}
}

// The time of a key's end is read under the queue's lock, so of two ends the one that
// waited for the other is never the earlier. The clock moves with each reading, and
// the transaction reads it as it begins.
func TestAKeysEndIsTimedUnderTheLock(t *testing.T) {
	var at atomic.Int64
	at.Store(1_800_000_000)
	q, err := Open(filepath.Join(t.TempDir(), "jobs.db"), func() time.Time { return time.Unix(at.Add(1), 0) }, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	k, _, err := q.CreateKey(DefaultTeam, "k", false, policy.Spec{}, "", "h-k", time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	own, err := q.AddAgent("a_1", json.RawMessage(`{"id":"a_1"}`), policy.Spec{}, agentrow.Change{Keys: []string{"a_1"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		key    string
		before int64 // readings up to the transaction's own
		end    func() error
	}{
		{k.ID, 1, func() error { _, err := q.RevokeKey(DefaultTeam, k.ID); return err }},
		{own, 2, func() error { return q.RemoveAgent("a_1", agentrow.Change{Keys: []string{"a_1"}}) }},
	} {
		was := at.Load()
		if err := c.end(); err != nil {
			t.Fatal(err)
		}
		var revoked int64
		if err := q.db.QueryRow(`SELECT revoked FROM api_keys WHERE id = ?`, c.key).Scan(&revoked); err != nil || time.Unix(0, revoked).Unix() <= was+c.before {
			t.Errorf("%s ended at reading %d, before the lock was held: %v", c.key, time.Unix(0, revoked).Unix()-was, err)
		}
	}
}
