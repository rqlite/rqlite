package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	command "github.com/rqlite/rqlite/v10/command/proto"
)

func Test_DB_PinnedTime_ErrorCleanup(t *testing.T) {
	for _, api := range []string{"execute", "request"} {
		for _, tx := range []bool{false, true} {
			for _, failure := range []string{"constraint", "cancel_query", "cancel_returning"} {
				t.Run(fmt.Sprintf("%s/tx=%t/%s", api, tx, failure), func(t *testing.T) {
					db, _ := mustCreateOnDiskDatabaseWAL(t)
					defer db.Close()
					mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY, ts TEXT DEFAULT (datetime('subsec')))`)
					stamp := &command.Timestamp{UnixNano: time.Date(2001, 9, 9, 1, 46, 40, 0, time.UTC).UnixNano()}
					req := &command.Request{Transaction: tx, PinTime: true}
					ctx := context.Background()
					if failure == "constraint" {
						req.Statements = []*command.Statement{
							{Sql: "INSERT INTO foo(id) VALUES(1)", Timestamp: stamp},
							{Sql: "INSERT INTO foo(id) VALUES(1)", Timestamp: stamp},
						}
					} else {
						var cancel context.CancelFunc
						ctx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
						defer cancel()
						query := "SELECT datetime('subsec') UNION ALL SELECT datetime('subsec')"
						if failure == "cancel_returning" {
							query = "INSERT INTO foo(id) VALUES(1), (2) RETURNING ts"
						}
						req.Statements = []*command.Statement{{Sql: query, Timestamp: stamp, ForceQuery: true, ForceStall: true}}
					}
					run := db.ExecuteWithContext
					if api == "request" {
						run = db.RequestWithContext
					}
					results, err := run(ctx, req, false)
					if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, sql.ErrTxDone) {
						t.Fatal(err)
					}
					if len(results) != len(req.Statements) {
						t.Fatalf("expected %d results, got %v (err=%v)", len(req.Statements), results, err)
					}
					last := results[len(results)-1]
					msg := last.GetE().GetError() + last.GetQ().GetError()
					if failure == "constraint" {
						if !strings.Contains(msg, "UNIQUE constraint failed") {
							t.Fatalf("expected constraint violation, got %v", results)
						}
						count := int64(1)
						if tx {
							count = 0
						}
						if got := mustQuery(db, "SELECT count(*) FROM foo")[0].Values[0].Parameters[0].GetI(); got != count {
							t.Fatalf("unexpected row count after failure: got %d, want %d", got, count)
						}
					} else if !strings.Contains(msg, "timeout") {
						t.Fatalf("expected timeout during row consumption, got %v", results)
					}

					// The next write has no timestamp and must use the real clock,
					// including if cancellation replaced the physical connection.
					mustExecute(db, "INSERT INTO foo(id) VALUES(9)")
					if got := asJSON(mustQuery(db, "SELECT ts > '2002' FROM foo WHERE id=9")[0].Values); got != `[[1]]` {
						t.Fatalf("clock remained pinned after failure: %s", got)
					}
				})
			}
		}
	}
}

func Test_DB_PinnedTime_CurrentDefaults(t *testing.T) {
	for _, tx := range []bool{false, true} {
		t.Run(fmt.Sprintf("tx=%t", tx), func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()
			created := time.Date(2001, 9, 9, 1, 46, 40, 0, time.UTC)
			inserted := created.Add(25 * time.Hour)
			results, err := db.Execute(&command.Request{
				Transaction: tx,
				PinTime:     true,
				Statements: []*command.Statement{
					{Sql: `CREATE TABLE foo (id INTEGER PRIMARY KEY,
						ts TEXT DEFAULT CURRENT_TIMESTAMP, d TEXT DEFAULT CURRENT_DATE, t TEXT DEFAULT CURRENT_TIME)`,
						Timestamp: &command.Timestamp{UnixNano: created.UnixNano()}},
					{Sql: "INSERT INTO foo(id) VALUES(1)", Timestamp: &command.Timestamp{UnixNano: inserted.UnixNano()}},
					{Sql: "INSERT INTO foo(id) VALUES(2)", Timestamp: &command.Timestamp{UnixNano: inserted.Add(time.Hour).UnixNano()}},
				},
			}, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 3 {
				t.Fatalf("unexpected results: %v", results)
			}
			for _, result := range results {
				if result.GetE() == nil || result.GetE().GetError() != "" {
					t.Fatalf("statement failed: %v", result)
				}
			}
			want := `[[1,"2001-09-10 02:46:40","2001-09-10","02:46:40"],[2,"2001-09-10 03:46:40","2001-09-10","03:46:40"]]`
			if got := asJSON(mustQuery(db, "SELECT * FROM foo ORDER BY id")[0].Values); got != want {
				t.Fatalf("defaults used schema creation time or a previous INSERT's time: got %s, want %s", got, want)
			}
		})
	}
}
