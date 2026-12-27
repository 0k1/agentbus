package jobs

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/policy"
	"github.com/staysup/agentbus/queue"
)

// A model call of a turn is refused from the moment a key its work belongs to has
// ended, in words that name no key; another turn's goes on.
func TestARelayedCallAsksTheWorksKeys(t *testing.T) {
	srv, q := newServerQ(t)
	s := srv.Config.Handler.(*Server)
	k, _, err := q.CreateKey(queue.DefaultTeam, "owner", false, policy.Spec{}, "", "h-owner", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	q.ReadRunKeysWith(func(run string) ([]string, error) { return map[string][]string{"ar_1": {k.ID}}[run], nil })
	turn := func(run string) queue.Job {
		j, _, err := q.CreateAskedTurn(queue.DefaultTeam, queue.Asked{Key: run + ".one", Scope: queue.StepScope(run), Sent: "one",
			Step: &queue.StepAsk{Step: queue.Step{Automation: "a", Run: run, Step: "one"}, Open: func() error { return nil }}},
			queue.Spec{Harness: "claude", AgentID: "claude", AgentBox: "asker", Folder: "/x", Prompt: "hi"}, queue.Links{})
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	of, other := turn("ar_1"), turn("ar_2")
	if no := s.mayStillSend(of); no != nil {
		t.Fatalf("before the end: %s", no.Body)
	}
	if _, err := q.RevokeKey(queue.DefaultTeam, k.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if no := s.mayStillSend(of); no == nil || no.Status != http.StatusForbidden || !strings.Contains(string(no.Body), turnKeyEnded) {
		t.Errorf("after it: %+v", no)
	}
	if no := s.mayStillSend(other); no != nil {
		t.Errorf("the other run's: %s", no.Body)
	}
}
