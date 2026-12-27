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

// indexed says e starts or ends a run, so it has its place in open_runs.
func indexed(e event.Event) bool {
	return e.Automation != nil && (e.Kind == event.AutomationRunStarted || e.Kind == event.AutomationRunEnded)
}

// indexRun keeps open_runs with e, in e's own write.
func indexRun(x execer, e event.Event) error {
	query, args := `DELETE FROM open_runs WHERE run = ?`, []any{e.Automation.Run}
	if e.Kind == event.AutomationRunStarted {
		query, args = `INSERT INTO open_runs(run, seq) VALUES(?, ?) ON CONFLICT DO NOTHING`, append(args, e.Seq)
	}
	if _, err := x.Exec(query, args...); err != nil {
		return fmt.Errorf("store: index a run: %w", err)
	}
	return nil
}

// indexRunsSQL makes open_runs of the events, and marks it made.
const indexRunsSQL = `DELETE FROM open_runs;
	INSERT INTO open_runs(run, seq)
		SELECT json_extract(data, '$.automation.run'), MIN(seq) FROM events WHERE kind = 'automation.run.started'
			AND json_extract(data, '$.automation.run') NOT IN
				(SELECT json_extract(data, '$.automation.run') FROM events WHERE kind = 'automation.run.ended')
		GROUP BY 1;
	INSERT INTO meta(key, value) VALUES('open_runs', '1') ON CONFLICT DO NOTHING;`

const openRunsSQL = `SELECT e.seq, e.data FROM open_runs o CROSS JOIN events e ON e.seq = o.seq ORDER BY o.seq`

// OpenRuns are the automation.run.started events of the runs that have not
// ended, oldest first, however many have.
func (s *Store) OpenRuns() ([]event.Event, error) { return s.wholeEvents(openRunsSQL) }
