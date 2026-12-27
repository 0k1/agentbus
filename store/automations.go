package store

// The events of automations and their runs. They are of no session and no turn
// (event.Automation), and each run's have ids fixed by the run and the step, so
// a run is read by its events' ids, a few point reads of events_id.

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/staysup/agentbus/event"
)

// eventsByIDsSQL reads n events by their ids. It names its index: left to
// itself SQLite takes events_turn, and reads every event of no session.
func eventsByIDsSQL(n int) string {
	return `SELECT seq, data FROM events INDEXED BY events_id WHERE session = '' AND turn = ''
		AND json_extract(data, '$.id') IN (?` + strings.Repeat(",?", n-1) + `) ORDER BY seq`
}

// EventsByID are the events of no session and no turn with these ids, oldest
// first. An id the record does not hold is left out.
func (s *Store) EventsByID(ids ...string) ([]event.Event, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return s.wholeEvents(eventsByIDsSQL(len(ids)), args...)
}

// WholeEvents are up to limit events of kind, whole, with seq greater than
// after, oldest first.
func (s *Store) WholeEvents(kind event.Kind, after int64, limit int) ([]event.Event, error) {
	return s.wholeEvents(`SELECT seq, data FROM events WHERE kind = ? AND seq > ? ORDER BY seq LIMIT ?`, string(kind), after, limit)
}

// WholeEventsBefore are up to limit events of kind, whole, with seq less than
// before (0: none is too new), newest first.
func (s *Store) WholeEventsBefore(kind event.Kind, before int64, limit int) ([]event.Event, error) {
	return s.wholeEvents(`SELECT seq, data FROM events WHERE kind = ?1 AND (?2 = 0 OR seq < ?2) ORDER BY seq DESC LIMIT ?3`, string(kind), before, limit)
}

func (s *Store) wholeEvents(query string, args ...any) ([]event.Event, error) {
	rows, err := s.r.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: read events: %w", err)
	}
	defer rows.Close()
	var out []event.Event
	for rows.Next() {
		var seq int64
		var data []byte
		if err := rows.Scan(&seq, &data); err != nil {
			return nil, fmt.Errorf("store: read events: %w", err)
		}
		var e event.Event
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, fmt.Errorf("store: read events: %w", err)
		}
		e.Seq = seq
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: read events: %w", err)
	}
	return out, nil
}

// indexed says e changes what is left to do for a run (left_runs, runs_below).
func indexed(e event.Event) bool {
	return e.Automation != nil && (e.Kind == event.AutomationRunStarted || e.Kind == event.AutomationRunEnded || e.Kind == event.AutomationRunDelivered)
}

// hears says a session hears how the run of ends: the one its file names, or that
// of the turn that called it. A run another step, a schedule or an event started
// has no such caller. hearsSQL is the same of an event's data.
func hears(of *event.Automation) bool {
	called := of.Trigger != "step" && of.Trigger != "schedule" && of.Trigger != "event"
	return of.ReportTo != "" || called && of.Turn != ""
}

const hearsSQL = `(COALESCE(json_extract(data, '$.automation.report_to'), '') != '' OR COALESCE(json_extract(data, '$.automation.turn'), '') != ''
				AND COALESCE(json_extract(data, '$.automation.trigger'), '') NOT IN ('step', 'schedule', 'event'))`

// indexRun keeps left_runs and runs_below with e, in e's own write.
func indexRun(x execer, e event.Event) error {
	run := e.Automation.Run
	var err error
	switch e.Kind {
	case event.AutomationRunStarted:
		_, err = x.Exec(`INSERT INTO left_runs(seq, run, hears, ended) VALUES(?, ?, ?, 0) ON CONFLICT DO NOTHING`, e.Seq, run, hears(e.Automation))
		for _, above := range append([]string{e.Automation.ID}, e.Automation.Runs...) {
			if err == nil && above != "" {
				_, err = x.Exec(`INSERT INTO runs_below(above, seq) VALUES(?, ?) ON CONFLICT DO NOTHING`, above, e.Seq)
			}
		}
	case event.AutomationRunEnded:
		if _, err = x.Exec(endBelowSQL, run); err != nil {
			break
		}
		if _, err = x.Exec(`UPDATE left_runs SET ended = 1 WHERE run = ?`, run); err == nil {
			_, err = x.Exec(`DELETE FROM left_runs WHERE run = ? AND NOT hears`, run)
		}
	default:
		_, err = x.Exec(`DELETE FROM left_runs WHERE run = ?`, run)
	}
	if err != nil {
		return fmt.Errorf("store: index a run: %w", err)
	}
	return nil
}

// endBelowSQL takes an ended run out of runs_below.
const endBelowSQL = `DELETE FROM runs_below WHERE seq = (SELECT seq FROM left_runs WHERE run = ?)`

// indexRunsMark says left_runs and runs_below are made, and by which shape of
// the two: a record marked with another makes them again.
const indexRunsMark = "2"

// indexRunsSQL makes left_runs and runs_below of the events, and marks them made.
const indexRunsSQL = `DELETE FROM left_runs; DELETE FROM runs_below;
	INSERT INTO left_runs(seq, run, hears, ended)
		SELECT seq, run, hears, ended FROM (
			SELECT MIN(seq) AS seq, json_extract(data, '$.automation.run') AS run, ` + hearsSQL + ` AS hears,
				json_extract(data, '$.automation.run') IN (SELECT json_extract(data, '$.automation.run') FROM events WHERE kind = 'automation.run.ended') AS ended
			FROM events WHERE kind = 'automation.run.started' GROUP BY 2)
		WHERE (hears OR NOT ended) AND run NOT IN (SELECT json_extract(data, '$.automation.run') FROM events WHERE kind = 'automation.run.delivered');
	INSERT INTO runs_below(above, seq)
		SELECT json_extract(e.data, '$.automation.id'), l.seq FROM left_runs l JOIN events e ON e.seq = l.seq
			WHERE l.ended = 0 AND json_extract(e.data, '$.automation.id') IS NOT NULL
		UNION SELECT r.value, l.seq FROM left_runs l JOIN events e ON e.seq = l.seq, json_each(e.data, '$.automation.below_runs') r WHERE l.ended = 0;
	INSERT INTO meta(key, value) VALUES('left_runs', '` + indexRunsMark + `') ON CONFLICT(key) DO UPDATE SET value = excluded.value;`

const leftRunsSQL = `SELECT e.seq, e.data FROM left_runs l CROSS JOIN events e ON e.seq = l.seq WHERE l.ended = ? AND l.seq > ? ORDER BY l.seq LIMIT ?`

// OpenRuns are the automation.run.started events of the runs that have not
// ended, oldest first, however many have.
func (s *Store) OpenRuns() ([]event.Event, error) { return s.wholeEvents(leftRunsSQL, 0, 0, -1) }

const openRunsBelowSQL = `SELECT e.seq, e.data FROM runs_below b CROSS JOIN events e ON e.seq = b.seq WHERE b.above = ? ORDER BY b.seq`

// OpenRunsBelow are such events of the open runs below above, at any depth: a
// run, or an automation, which every run of it is below. It reads no other run.
func (s *Store) OpenRunsBelow(above string) ([]event.Event, error) {
	return s.wholeEvents(openRunsBelowSQL, above)
}

// RunsToDeliver are up to limit such events, with seq greater than after, of the
// runs that have ended and whose result has yet to be delivered.
func (s *Store) RunsToDeliver(after int64, limit int) ([]event.Event, error) {
	return s.wholeEvents(leftRunsSQL, 1, after, limit)
}
