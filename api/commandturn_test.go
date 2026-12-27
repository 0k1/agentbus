package api

import (
	"net/http"
	"strings"
	"testing"
)

// A harness's name with no agent is refused, and the refusal names the package
// that makes one. Added, the name runs it; removed, it is refused as any agent
// that was; and added again it runs again, though a removed agent had the name as
// its id, as the ones the upgrade to 0.7.6 made do.
func TestAHarnessNameNeedsAnAgent(t *testing.T) {
	t.Parallel()
	e := newJobsEnv(t)
	turn := func(agent string) (int, string) {
		t.Helper()
		return with(t, e, token, "POST", "/api/v0/turns", `{"agent":"`+agent+`","prompt":"hi"}`)
	}
	refused := func(what, agent string, code int, want string) {
		t.Helper()
		if got, raw := turn(agent); got != code || !strings.Contains(raw, want) {
			t.Errorf("%s: %d %s, want %d with %q", what, got, raw, code, want)
		}
	}
	refused("opencode with no agent", "opencode", http.StatusBadRequest, `The package opencode makes one: POST /api/v0/agents with {\"from\":{\"package\":\"opencode\"}}`)
	refused("a name of nothing", "nobody", http.StatusBadRequest, `GET /api/v0/agents lists them"`)

	add := func(name string) {
		t.Helper()
		if code, raw := with(t, e, token, "POST", "/api/v0/agents", `{"from":{"package":"`+name+`"}}`); code != http.StatusCreated {
			t.Fatalf("add the package %s: %d %s", name, code, raw)
		}
		if code, raw := turn(name); code != http.StatusAccepted {
			t.Errorf("a turn naming %s once it is added: %d %s", name, code, raw)
		}
	}
	add("opencode")
	// claude is saved under its own name as its id (queuetest.General).
	if code, raw := turn("claude"); code != http.StatusAccepted {
		t.Fatalf("a turn naming claude: %d %s", code, raw)
	}
	if code, raw := with(t, e, token, "DELETE", "/api/v0/agents/claude", ""); code != http.StatusNoContent {
		t.Fatalf("remove claude: %d %s", code, raw)
	}
	refused("claude, removed", "claude", http.StatusForbidden, "was removed")
	add("claude")
}

// A command is no agent: none is saved on the shell or called by its name, no
// package makes one, no list has it, and it reviews nothing.
func TestAShellIsNoAgent(t *testing.T) {
	t.Parallel()
	e := newJobsEnv(t)
	for what, c := range map[string]struct{ path, body, want string }{
		"an agent on it":       {"/api/v0/agents", `{"name":"Runs","harness":"shell","access":"none","mode":"direct"}`, "runs commands, and no agent is saved on it"},
		"an agent of its name": {"/api/v0/agents", `{"name":"Shell","harness":"claude","access":"subscription","mode":"direct"}`, "is a command's"},
		"a review by it":       {"/api/v0/sessions", `{"agent":"shell","reviews":"t_x"}`, "runs commands"},
	} {
		if code, raw := with(t, e, token, "POST", c.path, c.body); code != http.StatusBadRequest || !strings.Contains(raw, c.want) {
			t.Errorf("%s: %d %s, want 400 with %q", what, code, raw, c.want)
		}
	}
	_, raw := with(t, e, token, "POST", "/api/v0/packages/check", "package: sh\nkind: agent\nversion: 1\ntitle: Sh\ndescription: Runs.\nspec: {name: Sh, harness: shell, access: none}")
	if !strings.Contains(raw, `"valid":false`) || !strings.Contains(raw, "spec.harness") {
		t.Errorf("a package on it: %s, want spec.harness refused", raw)
	}
	if _, raw := with(t, e, token, "GET", "/api/v0/agents", ""); strings.Contains(raw, "shell") {
		t.Errorf("the agents list it: %s", raw)
	}
	if code, raw := with(t, e, token, "POST", "/api/v0/turns", `{"agent":"shell","prompt":"ls"}`); code != http.StatusAccepted {
		t.Errorf("a command: %d %s", code, raw)
	}
}
