package store

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
)

// The open runs are what the events say: a run is open from its start to its
// end, each written twice or not, and the index made of the events again is the
// same.
func TestOpenRunsAreTheEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	put := func(kind event.Kind, run string) {
		t.Helper()
		if _, err := s.AppendOnce(event.Event{ID: string(kind) + run, Kind: kind, Time: time.Now(), Automation: &event.Automation{Run: run}}); err != nil {
			t.Fatal(err)
		}
	}
	want := func(when string, runs ...string) {
		t.Helper()
		evs, err := s.OpenRuns()
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, e := range evs {
			if e.Kind != event.AutomationRunStarted || e.Seq == 0 {
				t.Errorf("%s: %+v is no start", when, e)
			}
			got = append(got, e.Automation.Run)
		}
		if !slices.Equal(got, runs) {
			t.Errorf("%s: open %v, want %v", when, got, runs)
		}
	}
	want("none")
	for _, run := range []string{"ar_1", "ar_2", "ar_3"} {
		put(event.AutomationRunStarted, run)
	}
	put(event.AutomationRunEnded, "ar_2")
	put(event.AutomationRunStarted, "ar_2")
	put(event.AutomationRunEnded, "ar_2")
	want("written", "ar_1", "ar_3")
	// A record with no index, and one with a wrong one.
	for _, spoil := range []string{`DROP TABLE open_runs`, `DELETE FROM open_runs; INSERT INTO open_runs(seq, run) VALUES(2, 'ar_2')`} {
		if _, err := s.w.Exec(spoil + `; DELETE FROM meta WHERE key = 'open_runs'`); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s, err = Open(path); err != nil {
			t.Fatal(err)
		}
		want("made again", "ar_1", "ar_3")
	}
	put(event.AutomationRunEnded, "ar_1")
	want("after", "ar_3")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
