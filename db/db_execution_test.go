package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/random"

	"github.com/rqlite/go-sqlite3"
)

// Test_SQLForceQuery verifies that writes with RETURNING produce the same
// results with and without the legacy ForceQuery flag.
func Test_SQLForceQuery(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	// Try it with force, then without, and check that both writes took place.
	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING *`,
				ForceQuery: true,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	req.Statements[0].Sql = `INSERT INTO foo(id, name) VALUES(2, "fiona") RETURNING *`
	req.Statements[0].ForceQuery = false
	r, err = db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[2,"fiona"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	ro, err := db.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Now ensure it also works with Request (unified endpoint support)
	req.Statements[0].Sql = `INSERT INTO foo(id, name) VALUES(3, "fiona") RETURNING *`
	req.Statements[0].ForceQuery = true
	r, err = db.Request(req, false)
	if err != nil {
		t.Fatalf("failed to insert records via Request: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[3,"fiona"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_SQLForceQuery_Error(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	tests := []struct {
		sql        string
		forceQuery bool
		exp        string
	}{
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING name AS`,
			forceQuery: true,
			exp:        `[{"error":"incomplete input","error_v2":{"message":"incomplete input","sqlite":{"code":1,"extended_code":1}}}]`,
		},
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING xxx`,
			forceQuery: false,
			exp:        `[{"error":"no such column: xxx","error_v2":{"message":"no such column: xxx","sqlite":{"code":1,"extended_code":1}}}]`,
		},
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING xxx`,
			forceQuery: true,
			exp:        `[{"error":"no such column: xxx","error_v2":{"message":"no such column: xxx","sqlite":{"code":1,"extended_code":1}}}]`,
		},
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING name AS`,
			forceQuery: false,
			exp:        `[{"error":"incomplete input","error_v2":{"message":"incomplete input","sqlite":{"code":1,"extended_code":1}}}]`,
		},
	}
	for _, test := range tests {
		req := &command.Request{
			Statements: []*command.Statement{
				{
					Sql:        test.sql,
					ForceQuery: test.forceQuery,
				},
			},
		}
		r, err := db.Execute(req, false)
		if err != nil {
			t.Fatalf("failed to insert records: %s", err.Error())
		}
		if exp, got := test.exp, asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
}

func Test_SimpleTransaction(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(2, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(3, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(4, "fiona")`,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"last_insert_id":2,"rows_affected":1},{"last_insert_id":3,"rows_affected":1},{"last_insert_id":4,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	ro, err := db.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"],[3,"fiona"],[4,"fiona"]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_PartialFailTransaction(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(2, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(4, "fiona")`,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"last_insert_id":2,"rows_affected":1},{"error":"UNIQUE constraint failed: foo.id","error_v2":{"message":"UNIQUE constraint failed: foo.id","sqlite":{"code":19,"extended_code":1555}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	ro, err := db.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_PartialFailTransactionReturning tests that a transaction is rolled back
// when a statement with a RETURNING clause fails.
func Test_PartialFailTransactionReturning(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT UNIQUE)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	_, err = db.ExecuteStringStmt("CREATE TABLE bar (counter INTEGER NOT NULL)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	_, err = db.ExecuteStringStmt("INSERT INTO bar (counter) VALUES (0)")
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}

	// First insert succeeds.
	_, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("test")`)
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}

	// Now try a transaction where the first statement (with RETURNING) fails
	// due to a UNIQUE constraint, and the second statement updates a counter.
	// The entire transaction should be rolled back.
	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql:        `INSERT INTO foo(name) VALUES("test") RETURNING id, name`,
				ForceQuery: true,
			},
			{
				Sql: `UPDATE bar SET counter = counter + 1`,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to execute: %s", err.Error())
	}
	if exp, got := `[{"error":"UNIQUE constraint failed: foo.name","error_v2":{"message":"UNIQUE constraint failed: foo.name","sqlite":{"code":19,"extended_code":2067}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for execute\nexp: %s\ngot: %s", exp, got)
	}

	// Verify the counter was NOT incremented (transaction rolled back).
	ro, err := db.QueryStringStmt(`SELECT counter FROM bar`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["counter"],"types":["integer"],"values":[[0]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_DB_SimpleRequest(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, first TEXT, last TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	// create table-driven tests
	tests := []struct {
		name  string
		stmts []string
		exp   string
	}{
		{
			name: "insert",
			stmts: []string{
				`INSERT INTO foo(first, last) VALUES("albert", "einstein")`,
				`INSERT INTO foo(first, last) VALUES("isaac", "newton")`,
			},
			exp: `[{"last_insert_id":1,"rows_affected":1},{"last_insert_id":2,"rows_affected":1}]`,
		},
		{
			name: "select",
			stmts: []string{
				`SELECT * FROM foo`,
			},
			exp: `[{"columns":["id","first","last"],"types":["integer","text","text"],"values":[[1,"albert","einstein"],[2,"isaac","newton"]]}]`,
		},
		{
			name: "update",
			stmts: []string{
				`UPDATE foo SET first="isaac", last="asimov" WHERE id=2`,
			},
			exp: `[{"last_insert_id":2,"rows_affected":1}]`,
		},
		{
			name: "insert and select",
			stmts: []string{
				`INSERT INTO foo(first, last) VALUES("richard", "feynman")`,
				`SELECT COUNT(*) FROM foo`,
				`SELECT last FROM foo WHERE first="richard"`,
			},
			exp: `[{"last_insert_id":3,"rows_affected":1},{"columns":["COUNT(*)"],"types":["integer"],"values":[[3]]},{"columns":["last"],"types":["text"],"values":[["feynman"]]}]`,
		},
		{
			name: "insert and select nonexistent table",
			stmts: []string{
				`INSERT INTO foo(first, last) VALUES("paul", "dirac")`,
				`SELECT COUNT(*) FROM foo`,
				`SELECT * FROM bar`,
			},
			exp: `[{"last_insert_id":4,"rows_affected":1},{"columns":["COUNT(*)"],"types":["integer"],"values":[[4]]},{"error":"no such table: bar","error_v2":{"message":"no such table: bar","sqlite":{"code":1,"extended_code":1}}}]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := db.RequestStringStmts(tt.stmts)
			if err != nil {
				t.Fatalf("failed to request empty statements: %s", err.Error())
			}
			if exp, got := tt.exp, asJSON(r); exp != got {
				t.Fatalf(`Test "%s" failed, unexpected results for request exp: %s got: %s`, tt.name, exp, got)
			}
		})
	}
}

func Test_DB_ExecuteMutation(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	responses, err := db.Execute(&command.Request{
		Statements: []*command.Statement{
			{Sql: `CREATE TABLE foo (id INT NOT NULL UNIQUE)`},
			{Sql: `INSERT INTO foo VALUES (1)`},
			{Sql: `UPDATE foo SET id = 2 WHERE id = 1`},
			{Sql: `DELETE FROM foo WHERE id = 2`},
			{Sql: `DELETE FROM foo WHERE id = 2`}, // A successful write affecting no rows.
			{Sql: `INSERT INTO foo VALUES (NULL)`},
		},
	}, false)
	if err != nil {
		t.Fatalf("failed to execute: %s", err)
	}
	if len(responses) != 6 {
		t.Fatalf("unexpected response count: got %d, exp 6", len(responses))
	}
	for i, response := range responses[:5] {
		if response.GetE() == nil || response.GetE().GetError() != "" {
			t.Fatalf("statement %d failed: %s", i, asJSON(response))
		}
		if !response.GetMutated() {
			t.Errorf("statement %d: expected mutation", i)
		}
	}
	if responses[5].GetE().GetError() == "" {
		t.Fatal("expected NOT NULL constraint error")
	}
	if responses[5].GetMutated() {
		t.Fatal("failed write reported a mutation")
	}
}

// Test_DB_Execute_PinnedTime tests that a statement which carries a timestamp
// is executed with that timestamp as the current time, if the request asks
// for it, wherever the current time is read from while the statement runs.
func Test_DB_Execute_PinnedTime(t *testing.T) {
	ts1 := time.Date(2001, 9, 9, 1, 46, 40, 123456789, time.UTC)
	ts2 := ts1.Add(time.Hour)
	const pinned1 = "2001-09-09 01:46:40.123"
	const pinned2 = "2001-09-09 02:46:40.123"
	stamp := func(ts time.Time) *command.Timestamp {
		return &command.Timestamp{UnixNano: ts.UnixNano()}
	}

	for _, tx := range []bool{false, true} {
		t.Run(fmt.Sprintf("tx=%t", tx), func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()

			// The current time is read by a column default, by a trigger, and by
			// whatever each INSERT supplies for d2.
			mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY, d1 TEXT DEFAULT (datetime('subsec')), d2 TEXT)`)
			mustExecute(db, `CREATE TABLE log (id INTEGER, d TEXT)`)
			mustExecute(db, `CREATE TRIGGER trg AFTER INSERT ON foo BEGIN INSERT INTO log VALUES (NEW.id, datetime('subsec')); END`)

			responses, err := db.Execute(&command.Request{
				Transaction: tx,
				PinTime:     true,
				Statements: []*command.Statement{
					{
						Sql:       `INSERT INTO foo(id, d2) VALUES (1, datetime('now', 'subsec'))`,
						Timestamp: stamp(ts1),
					},
					{
						// Each statement is pinned to its own timestamp, and 'now'
						// passed as a parameter is no different to a literal.
						Sql:        `INSERT INTO foo(id, d2) VALUES (2, datetime(?, 'subsec'))`,
						Parameters: []*command.Parameter{{Value: &command.Parameter_S{S: "now"}}},
						Timestamp:  stamp(ts2),
					},
					{
						// The same goes for 'now' passed as a named parameter.
						Sql:        `INSERT INTO foo(id, d2) VALUES (3, datetime(:when, 'subsec'))`,
						Parameters: []*command.Parameter{{Name: "when", Value: &command.Parameter_S{S: "now"}}},
						Timestamp:  stamp(ts2),
					},
					{
						// No timestamp.
						Sql: `INSERT INTO foo(id, d2) VALUES (4, datetime('now', 'subsec'))`,
					},
					{
						// A timestamp of zero is the same as no timestamp.
						Sql:       `INSERT INTO foo(id, d2) VALUES (5, datetime('now', 'subsec'))`,
						Timestamp: &command.Timestamp{},
					},
					{
						// The time stays pinned while returned rows are read.
						Sql:        `INSERT INTO foo(id) VALUES (6) RETURNING d1, datetime('subsec')`,
						ForceQuery: true,
						Timestamp:  stamp(ts1),
					},
				},
			}, false)
			if err != nil {
				t.Fatalf("failed to execute: %s", err)
			}
			if len(responses) != 6 {
				t.Fatalf("unexpected response count: got %d, exp 6", len(responses))
			}
			for i, response := range responses[:5] {
				if response.GetE() == nil || response.GetE().GetError() != "" {
					t.Fatalf("statement %d failed: %s", i, asJSON(response))
				}
			}
			if exp, got := fmt.Sprintf(`[["%s","%s"]]`, pinned1, pinned1), asJSON(responses[5].GetQ().GetValues()); exp != got {
				t.Fatalf("unexpected RETURNING rows, expected %s, got %s", exp, got)
			}

			// Rows written by a statement with a timestamp hold exactly that time.
			rows := mustQuery(db, `SELECT foo.id, d1, d2, d FROM foo JOIN log ON foo.id = log.id WHERE foo.id IN (1, 2, 3, 6) ORDER BY foo.id`)
			exp := fmt.Sprintf(`[[1,"%[1]s","%[1]s","%[1]s"],[2,"%[2]s","%[2]s","%[2]s"],[3,"%[2]s","%[2]s","%[2]s"],[6,"%[1]s",null,"%[1]s"]]`, pinned1, pinned2)
			if got := asJSON(rows[0].GetValues()); exp != got {
				t.Fatalf("unexpected rows for pinned statements, expected %s, got %s", exp, got)
			}

			// Rows written by a statement without one hold the actual time, which
			// shows the pinned time does not outlast the statement it was for.
			rows = mustQuery(db, `SELECT count(*) FROM foo JOIN log ON foo.id = log.id
				WHERE foo.id IN (4, 5) AND d1 > '2002' AND d2 > '2002' AND d > '2002'`)
			if exp, got := `[[2]]`, asJSON(rows[0].GetValues()); exp != got {
				t.Fatalf("unexpected count of rows holding the actual time, expected %s, got %s", exp, got)
			}

			// A request which does not ask for the time to be pinned is executed
			// with the actual time, whatever timestamps its statements carry.
			responses, err = db.Execute(&command.Request{
				Transaction: tx,
				Statements: []*command.Statement{
					{
						Sql:       `INSERT INTO foo(id, d2) VALUES (7, datetime('now', 'subsec'))`,
						Timestamp: stamp(ts1),
					},
					{
						Sql:        `INSERT INTO foo(id, d2) VALUES (8, datetime(?, 'subsec'))`,
						Parameters: []*command.Parameter{{Value: &command.Parameter_S{S: "now"}}},
						Timestamp:  stamp(ts2),
					},
				},
			}, false)
			if err != nil {
				t.Fatalf("failed to execute: %s", err)
			}
			if exp, got := `[{"last_insert_id":7,"rows_affected":1},{"last_insert_id":8,"rows_affected":1}]`, asJSON(responses); exp != got {
				t.Fatalf("unexpected results for unpinned request, expected %s, got %s", exp, got)
			}
			rows = mustQuery(db, `SELECT count(*) FROM foo JOIN log ON foo.id = log.id
				WHERE foo.id IN (7, 8) AND d1 > '2002' AND d2 > '2002' AND d > '2002'`)
			if exp, got := `[[2]]`, asJSON(rows[0].GetValues()); exp != got {
				t.Fatalf("unexpected count of rows from unpinned request holding the actual time, expected %s, got %s", exp, got)
			}
		})
	}
}

// Test_DB_Request_PinnedTime tests that a statement of a request which
// carries a timestamp is executed with that timestamp as the current time, if
// the request asks for it, whether the statement is a write or a query.
func Test_DB_Request_PinnedTime(t *testing.T) {
	ts1 := time.Date(2001, 9, 9, 1, 46, 40, 123456789, time.UTC)
	ts2 := ts1.Add(time.Hour)
	const pinned1 = "2001-09-09 01:46:40.123"
	const pinned2 = "2001-09-09 02:46:40.123"
	stamp := func(ts time.Time) *command.Timestamp {
		return &command.Timestamp{UnixNano: ts.UnixNano()}
	}
	now := []*command.Parameter{{Value: &command.Parameter_S{S: "now"}}}

	for _, tx := range []bool{false, true} {
		t.Run(fmt.Sprintf("tx=%t", tx), func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()
			mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY, d1 TEXT DEFAULT (datetime('subsec')), d2 TEXT)`)

			responses, err := db.Request(&command.Request{
				Transaction: tx,
				PinTime:     true,
				Statements: []*command.Statement{
					{Sql: `INSERT INTO foo(id) VALUES (1)`, Timestamp: stamp(ts1)},
					{Sql: `SELECT datetime('subsec')`, Timestamp: stamp(ts2)},
					// 'now' passed as a parameter is no different to a literal,
					// in a write or in a query.
					{Sql: `INSERT INTO foo(id, d2) VALUES (2, datetime(?, 'subsec'))`, Parameters: now, Timestamp: stamp(ts2)},
					{Sql: `SELECT datetime(?, 'subsec')`, Parameters: now, Timestamp: stamp(ts1)},
					{Sql: `INSERT INTO foo(id) VALUES (3)`},
					{Sql: `SELECT datetime('subsec') > '2002'`},
					{Sql: `SELECT id, d1, d2 FROM foo WHERE d1 < '2002' ORDER BY id`},
				},
			}, false)
			if err != nil {
				t.Fatalf("failed to request: %s", err)
			}
			if len(responses) != 7 {
				t.Fatalf("unexpected response count: got %d, exp 7", len(responses))
			}

			// A query sees its own timestamp, not that of the write before it.
			if exp, got := fmt.Sprintf(`[["%s"]]`, pinned2), asJSON(responses[1].GetQ().GetValues()); exp != got {
				t.Fatalf("unexpected time for pinned query, expected %s, got %s", exp, got)
			}
			if exp, got := fmt.Sprintf(`[["%s"]]`, pinned1), asJSON(responses[3].GetQ().GetValues()); exp != got {
				t.Fatalf("unexpected time for pinned query passed a parameter, expected %s, got %s", exp, got)
			}
			// A query with no timestamp sees the actual time, which shows the
			// pinned time does not outlast the statement it was for.
			if exp, got := `[[1]]`, asJSON(responses[5].GetQ().GetValues()); exp != got {
				t.Fatalf("query with no timestamp did not see the actual time, got %s", got)
			}
			// Only the writes with a timestamp stored the pinned time.
			exp := fmt.Sprintf(`[[1,"%[1]s",null],[2,"%[2]s","%[2]s"]]`, pinned1, pinned2)
			if got := asJSON(responses[6].GetQ().GetValues()); exp != got {
				t.Fatalf("unexpected rows holding a pinned time, expected %s, got %s", exp, got)
			}

			// A request which does not ask for the time to be pinned is executed
			// with the actual time, whatever timestamps its statements carry.
			responses, err = db.Request(&command.Request{
				Transaction: tx,
				Statements: []*command.Statement{
					{Sql: `INSERT INTO foo(id, d2) VALUES (4, datetime(?, 'subsec'))`, Parameters: now, Timestamp: stamp(ts1)},
					{Sql: `SELECT datetime(?, 'subsec') > '2002'`, Parameters: now, Timestamp: stamp(ts2)},
					{Sql: `SELECT count(*) FROM foo WHERE id = 4 AND d1 > '2002' AND d2 > '2002'`},
				},
			}, false)
			if err != nil {
				t.Fatalf("failed to request: %s", err)
			}
			if len(responses) != 3 {
				t.Fatalf("unexpected response count: got %d, exp 3", len(responses))
			}
			if exp, got := `[[1]]`, asJSON(responses[1].GetQ().GetValues()); exp != got {
				t.Fatalf("query in unpinned request did not see the actual time, got %s", got)
			}
			if exp, got := `[[1]]`, asJSON(responses[2].GetQ().GetValues()); exp != got {
				t.Fatalf("write in unpinned request did not store the actual time, got %s", got)
			}
		})
	}
}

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

// zeroSeedBlob1 and zeroSeedBlob2 are the first and second 8 bytes of the
// sequence generated from a seed of 32 zero bytes. They are the start of the
// ChaCha20 keystream for an all-zero key and nonce, as published in RFC 8439.
const (
	zeroSeedBlob1 = "76B8E0ADA0F13D90"
	zeroSeedBlob2 = "405D6AE55386BD28"
)

// Test_DB_Request_SeededRandom tests that a request which asks for its seed
// to be used gets the random values fixed by that seed, as one sequence
// running through its statements.
func Test_DB_Request_SeededRandom(t *testing.T) {
	for _, tx := range []bool{false, true} {
		t.Run(fmt.Sprintf("tx=%t", tx), func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()

			responses, err := db.Request(&command.Request{
				Transaction: tx,
				PinRandom:   true,
				RandomSeed:  make([]byte, 32),
				Statements: []*command.Statement{
					{Sql: `SELECT hex(randomblob(8))`},
					{Sql: `SELECT hex(randomblob(8))`},
				},
			}, false)
			if err != nil {
				t.Fatalf("failed to request: %s", err)
			}
			if exp, got := `[["`+zeroSeedBlob1+`"]]`, asJSON(responses[0].GetQ().GetValues()); exp != got {
				t.Fatalf("unexpected value from first statement, expected %s, got %s", exp, got)
			}
			if exp, got := `[["`+zeroSeedBlob2+`"]]`, asJSON(responses[1].GetQ().GetValues()); exp != got {
				t.Fatalf("unexpected value from second statement, expected %s, got %s", exp, got)
			}
		})
	}
}

// Test_DB_Request_RandomNotSeeded tests that a request gets real random
// values if it does not ask for its seed to be used, or has no seed.
func Test_DB_Request_RandomNotSeeded(t *testing.T) {
	for _, tt := range []struct {
		name      string
		pinRandom bool
		seed      []byte
	}{
		{"seed not asked for", false, make([]byte, 32)},
		{"no seed", true, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()

			responses, err := db.Request(&command.Request{
				PinRandom:  tt.pinRandom,
				RandomSeed: tt.seed,
				Statements: []*command.Statement{
					{Sql: `SELECT hex(randomblob(8))`},
				},
			}, false)
			if err != nil {
				t.Fatalf("failed to request: %s", err)
			}
			if got := asJSON(responses[0].GetQ().GetValues()); got == `[["`+zeroSeedBlob1+`"]]` {
				t.Fatalf("request was incorrectly seeded, got %s", got)
			}
		})
	}
}

// Test_DB_Query_RandomNotSeeded tests that a query, which runs on a
// read-only connection, gets real random values whatever it asks for.
func Test_DB_Query_RandomNotSeeded(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	rows, err := db.Query(&command.Request{
		PinRandom:  true,
		RandomSeed: make([]byte, 32),
		Statements: []*command.Statement{
			{Sql: `SELECT hex(randomblob(8))`},
		},
	}, false)
	if err != nil {
		t.Fatalf("failed to query: %s", err)
	}
	if got := asJSON(rows[0].GetValues()); got == `[["`+zeroSeedBlob1+`"]]` {
		t.Fatalf("query was incorrectly seeded, got %s", got)
	}
}

// Test_DB_SeededRandom_SeedRemoved tests that the seed does not outlast the
// request it was for, whether that request succeeded or failed.
func Test_DB_SeededRandom_SeedRemoved(t *testing.T) {
	for _, api := range []string{"execute", "request"} {
		for _, sql := range []string{`INSERT INTO foo(id) VALUES (1)`, `INSERT INTO nonexistent(id) VALUES (1)`} {
			t.Run(api+"/"+sql, func(t *testing.T) {
				db, _ := mustCreateOnDiskDatabaseWAL(t)
				defer db.Close()
				mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY)`)

				// This request uses none of the sequence. If its seed were left
				// in place the query below would get the start of the sequence.
				req := &command.Request{
					PinRandom:  true,
					RandomSeed: make([]byte, 32),
					Statements: []*command.Statement{{Sql: sql}},
				}
				var err error
				if api == "execute" {
					_, err = db.Execute(req, false)
				} else {
					_, err = db.Request(req, false)
				}
				if err != nil {
					t.Fatalf("failed to %s: %s", api, err)
				}

				responses, err := db.Request(&command.Request{
					Statements: []*command.Statement{{Sql: `SELECT hex(randomblob(8))`}},
				}, false)
				if err != nil {
					t.Fatalf("failed to request: %s", err)
				}
				if got := asJSON(responses[0].GetQ().GetValues()); got == `[["`+zeroSeedBlob1+`"]]` {
					t.Fatalf("seed was still in place after the request, got %s", got)
				}
			})
		}
	}
}

// Test_DB_SeededRandom_InvalidSeed tests that a request which asks for a
// seed of the wrong length to be used fails, and runs none of its statements.
// Inside this package a seed is an array, so a seed of the wrong length does
// not compile. But a request carries its seed as bytes, of any length, and
// this is the check made when those bytes are turned into a seed.
func Test_DB_SeededRandom_InvalidSeed(t *testing.T) {
	for _, api := range []string{"execute", "request"} {
		t.Run(api, func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()
			mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY)`)

			req := &command.Request{
				PinRandom:  true,
				RandomSeed: make([]byte, 31),
				Statements: []*command.Statement{{Sql: `INSERT INTO foo(id) VALUES (1)`}},
			}
			var err error
			if api == "execute" {
				_, err = db.Execute(req, false)
			} else {
				_, err = db.Request(req, false)
			}
			if !errors.Is(err, ErrInvalidRandomSeed) {
				t.Fatalf("expected ErrInvalidRandomSeed, got %v", err)
			}
			if exp, got := `[[0]]`, asJSON(mustQuery(db, `SELECT COUNT(*) FROM foo`)[0].GetValues()); exp != got {
				t.Fatalf("statement ran despite the invalid seed, expected %s, got %s", exp, got)
			}
		})
	}
}

// Test_DB_SeededRandom_SameOnEveryDatabase tests that two databases which
// run the same request with the same seed end up holding the same random
// values, wherever in the statements those values are generated.
func Test_DB_SeededRandom_SameOnEveryDatabase(t *testing.T) {
	for _, api := range []string{"execute", "request"} {
		for _, tx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/tx=%t", api, tx), func(t *testing.T) {
				var foo, log [2]string
				for i := range 2 {
					db, _ := mustCreateOnDiskDatabaseWAL(t)
					defer db.Close()

					// A random value is generated by a column default, by a
					// trigger, and by the INSERT statements themselves.
					mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY, r1 INTEGER DEFAULT (random()), r2 INTEGER, r3 BLOB)`)
					mustExecute(db, `CREATE TABLE log (id INTEGER, r INTEGER)`)
					mustExecute(db, `CREATE TRIGGER trg AFTER INSERT ON foo BEGIN INSERT INTO log VALUES (NEW.id, random()); END`)

					req := &command.Request{
						Transaction: tx,
						PinRandom:   true,
						RandomSeed:  []byte("0123456789abcdef0123456789abcdef"),
						Statements: []*command.Statement{
							{Sql: `INSERT INTO foo(id, r2) VALUES (1, random())`},
							{
								Sql:        `INSERT INTO foo(id, r3) VALUES (2, randomblob(?))`,
								Parameters: []*command.Parameter{{Value: &command.Parameter_I{I: 16}}},
							},
							{Sql: `INSERT INTO foo(id) VALUES (3)`},
							// A value is generated for each of the three rows
							// already in the table, adding rows 4, 5 and 6.
							{Sql: `INSERT INTO foo(r2) SELECT random() FROM foo`},
						},
					}
					var responses []*command.ExecuteQueryResponse
					var err error
					if api == "execute" {
						responses, err = db.Execute(req, false)
					} else {
						responses, err = db.Request(req, false)
					}
					if err != nil {
						t.Fatalf("failed to %s: %s", api, err)
					}
					for j, r := range responses {
						if r.GetE().GetError() != "" {
							t.Fatalf("statement %d failed: %s", j, r.GetE().GetError())
						}
					}
					foo[i] = asJSON(mustQuery(db, `SELECT id, r1, r2, hex(r3) FROM foo ORDER BY id`)[0].GetValues())
					log[i] = asJSON(mustQuery(db, `SELECT id, r FROM log ORDER BY id`)[0].GetValues())

					// The sequence runs on from one statement to the next, so no
					// two rows were given the same value by the column default.
					if exp, got := `[[6]]`, asJSON(mustQuery(db, `SELECT COUNT(DISTINCT r1) FROM foo`)[0].GetValues()); exp != got {
						t.Fatalf("column default did not give each row its own value, expected %s, got %s", exp, got)
					}

					// Nor were any two rows given the same value by the INSERT
					// which generates a value for each row it selects.
					if exp, got := `[[3]]`, asJSON(mustQuery(db, `SELECT COUNT(DISTINCT r2) FROM foo WHERE id > 3`)[0].GetValues()); exp != got {
						t.Fatalf("INSERT ... SELECT did not give each row its own value, expected %s, got %s", exp, got)
					}
				}
				if foo[0] != foo[1] {
					t.Fatalf("rows of foo differ between the databases:\n%s\n%s", foo[0], foo[1])
				}
				if log[0] != log[1] {
					t.Fatalf("rows of log differ between the databases:\n%s\n%s", log[0], log[1])
				}
			})
		}
	}
}

// Test_DB_ExecuteReturning verifies that result columns are preserved when a
// write matches no rows and that comments and literals do not change the response.
func Test_DB_ExecuteReturning(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY, name TEXT)`)

	for _, tt := range []struct {
		sql  string
		want string
	}{
		{`INSERT INTO foo VALUES (1, 'RETURNING')`, `[{"last_insert_id":1,"rows_affected":1}]`},
		{`UPDATE foo SET name = 'a' /* returning id */`, `[{"last_insert_id":1,"rows_affected":1}]`},
		{`UPDATE foo SET name = 'b' WHERE id = 2 ReTuRnInG id`, `[{"columns":["id"],"types":["integer"]}]`},
		{`WITH ids AS (SELECT 1) DELETE FROM foo WHERE id IN ids RETURNING name`, `[{"columns":["name"],"types":["text"],"values":[["a"]]}]`},
		{`/* RETURNING */ ; PRAGMA journal_mode`, `[{}]`},
	} {
		results, err := db.ExecuteStringStmt(tt.sql)
		if err != nil {
			t.Fatalf("execute %q: %v", tt.sql, err)
		}
		if got := asJSON(results); got != tt.want {
			t.Errorf("%q returned %s, want %s", tt.sql, got, tt.want)
		}
	}
}

// Test_DB_ExecuteMutationReturning verifies that successful writes with
// RETURNING count as mutations even when they return no rows.
func Test_DB_ExecuteMutationReturning(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, `CREATE TABLE foo (id INT NOT NULL UNIQUE)`)

	responses, err := db.Execute(&command.Request{
		Statements: []*command.Statement{
			{Sql: `INSERT INTO foo VALUES (1) RETURNING id`},
			{Sql: `UPDATE foo SET id = 2 WHERE id = 1 RETURNING id`},
			{Sql: `DELETE FROM foo WHERE id = 2 RETURNING id`},
			{Sql: `DELETE FROM foo WHERE id = 2 RETURNING id`},
			{Sql: `INSERT INTO foo VALUES (NULL) RETURNING id`},
		},
	}, false)
	if err != nil {
		t.Fatalf("failed to execute: %s", err)
	}
	if len(responses) != 5 {
		t.Fatalf("unexpected response count: got %d, exp 5", len(responses))
	}
	for i, response := range responses[:4] {
		if response.GetQ() == nil || response.GetQ().GetError() != "" {
			t.Fatalf("statement %d failed: %s", i, asJSON(response))
		}
		if !response.GetMutated() {
			t.Errorf("statement %d: expected mutation", i)
		}
	}
	if responses[4].GetE().GetError() == "" {
		t.Fatal("expected NOT NULL constraint error")
	}
	if responses[4].GetMutated() {
		t.Fatal("failed write reported a mutation")
	}
}

// Test_DB_RequestStatementResults verifies that a transaction can return rows
// from a write to a newly created table and explain a write without applying it.
func Test_DB_RequestStatementResults(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	results, err := db.Request(&command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{Sql: `CREATE TABLE foo (id INTEGER PRIMARY KEY)`},
			{Sql: `INSERT INTO foo VALUES (1) RETURNING id`},
			{Sql: `EXPLAIN QUERY PLAN DELETE FROM foo WHERE id = 1`},
			{Sql: `SELECT id FROM foo`},
			{Sql: `PRAGMA journal_mode`},
		},
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 5 {
		t.Fatalf("unexpected results: %s", asJSON(results))
	}
	if !results[1].Mutated || results[2].Mutated || len(results[2].GetQ().GetColumns()) == 0 {
		t.Fatalf("expected a write followed by a read-only query plan: %s", asJSON(results))
	}
	for _, i := range []int{1, 3} {
		if got, want := asJSON(results[i:i+1]), `[{"columns":["id"],"types":["integer"],"values":[[1]]}]`; got != want {
			t.Errorf("result %d = %s, want %s", i, got, want)
		}
	}
	if got := asJSON(results[4:]); got != `[{}]` {
		t.Errorf("unexpected PRAGMA result: %s", got)
	}
}

func Test_DB_RequestMutation(t *testing.T) {
	tests := []struct {
		name    string
		stmts   []*command.Statement
		tx      bool
		mutated []bool
		count   int64
	}{
		{
			name: "empty",
		},
		{
			name:    "read with ForceQuery",
			mutated: []bool{false},
			stmts: []*command.Statement{
				{Sql: `SELECT * FROM foo`, ForceQuery: true},
			},
		},
		{
			name: "returning",
			stmts: []*command.Statement{
				{Sql: `INSERT INTO foo VALUES (1) RETURNING id`, ForceQuery: true},
			},
			mutated: []bool{true},
			count:   1,
		},
		{
			name: "schema changes within batch",
			stmts: []*command.Statement{
				{Sql: `ALTER TABLE foo ADD COLUMN name TEXT`},
				{Sql: `INSERT INTO foo VALUES (1, 'fiona') RETURNING name`, ForceQuery: true},
			},
			tx:      true,
			mutated: []bool{true, true},
			count:   1,
		},
		{
			name: "no rows affected",
			stmts: []*command.Statement{
				{Sql: `DELETE FROM foo RETURNING id`, ForceQuery: true},
			},
			mutated: []bool{true},
		},
		{
			name:    "failed write",
			mutated: []bool{false},
			stmts: []*command.Statement{
				{Sql: `INSERT INTO foo VALUES (NULL) RETURNING id`, ForceQuery: true},
			},
		},
		{
			name: "rolled back transaction",
			stmts: []*command.Statement{
				{Sql: `INSERT INTO foo VALUES (1) RETURNING id`, ForceQuery: true},
				{Sql: `INSERT INTO foo VALUES (1) RETURNING id`, ForceQuery: true},
			},
			tx:      true,
			mutated: []bool{true, false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()
			mustExecute(db, `CREATE TABLE foo (id INT NOT NULL UNIQUE)`)

			responses, err := db.Request(&command.Request{
				Statements:  tt.stmts,
				Transaction: tt.tx,
			}, false)
			if err != nil {
				t.Fatalf("failed to make request: %s", err)
			}
			if len(responses) != len(tt.mutated) {
				t.Fatalf("unexpected response count: got %d, exp %d", len(responses), len(tt.mutated))
			}
			for i, response := range responses {
				if got := response.GetMutated(); got != tt.mutated[i] {
					t.Fatalf("response %d: unexpected mutation flag: got %t, exp %t", i, got, tt.mutated[i])
				}
			}
			r, err := db.QueryStringStmt(`SELECT COUNT(*) FROM foo`)
			if err != nil {
				t.Fatalf("failed to query row count: %s", err)
			}
			if len(r) != 1 || r[0].Error != "" || len(r[0].Values) != 1 {
				t.Fatalf("unexpected row count result: %s", asJSON(r))
			}
			if got := r[0].Values[0].Parameters[0].GetI(); got != tt.count {
				t.Fatalf("unexpected row count: got %d, exp %d", got, tt.count)
			}
		})
	}
}

// Test_DB_SimpleRequestTx tests that a transaction is rolled back when an error occurs, and that
// subsequent statements after the failed statement are not processed. This also checks that
// the code which checks if the statement is a query or not works when holding a transaction.
func Test_DB_SimpleRequestTx(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	mustExecute(db, `CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)
	mustExecute(db, `INSERT INTO foo(id, name) VALUES(1, "fiona")`)

	request := &command.Request{
		Statements: []*command.Statement{
			{
				Sql: `INSERT INTO foo(id, name) VALUES(2, "declan")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(3, "dana")`,
			},
		},
		Transaction: true,
	}
	r, err := db.Request(request, false)
	if err != nil {
		t.Fatalf("failed to make request: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":2,"rows_affected":1},{"error":"UNIQUE constraint failed: foo.id","error_v2":{"message":"UNIQUE constraint failed: foo.id","sqlite":{"code":19,"extended_code":1555}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_DB_RequestTxReadsOwnWrites tests that a query inside a transactional
// request sees the writes that came before it in the same request, which is
// only true because every statement in a request runs on the same connection.
func Test_DB_RequestTxReadsOwnWrites(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	mustExecute(db, `CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)

	request := &command.Request{
		Statements: []*command.Statement{
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `SELECT * FROM foo`,
			},
		},
		Transaction: true,
	}
	r, err := db.Request(request, false)
	if err != nil {
		t.Fatalf("failed to make request: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_DB_RequestTxPrepareError(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	mustExecute(db, `CREATE TABLE foo(id INTEGER)`)
	r, err := db.Request(&command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{Sql: `INSERT INTO foo VALUES(1)`},
			{Sql: `INSERT INTO missing VALUES(2)`},
			{Sql: `INSERT INTO foo VALUES(3)`},
		},
	}, false)
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"error":"no such table: missing","error_v2":{"message":"no such table: missing","sqlite":{"code":1,"extended_code":1}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}

	rows, err := db.QueryStringStmt(`SELECT COUNT(*) FROM foo`)
	if err != nil {
		t.Fatalf("failed to query row count: %s", err)
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[0]]}]`, asJSON(rows); exp != got {
		t.Fatalf("transaction was not rolled back\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_DB_RequestPrepareError(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	mustExecute(db, `CREATE TABLE foo(id INTEGER)`)
	r, err := db.Request(&command.Request{
		Statements: []*command.Statement{
			{Sql: `INSERT INTO foo VALUES(1)`},
			{Sql: `INSERT INTO missing VALUES(2)`},
			{Sql: `INSERT INTO foo VALUES(3)`},
		},
	}, false)
	if err != nil {
		t.Fatalf("failed to make request: %s", err)
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"error":"no such table: missing","error_v2":{"message":"no such table: missing","sqlite":{"code":1,"extended_code":1}}},{"last_insert_id":2,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}

	rows, err := db.QueryStringStmt(`SELECT id FROM foo ORDER BY id`)
	if err != nil {
		t.Fatalf("failed to query rows: %s", err)
	}
	if exp, got := `[{"columns":["id"],"types":["integer"],"values":[[1],[3]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected rows\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_DB_PartialFail(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	req := &command.Request{
		Statements: []*command.Statement{
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(2, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(4, "fiona")`,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"last_insert_id":2,"rows_affected":1},{"error":"UNIQUE constraint failed: foo.id","error_v2":{"message":"UNIQUE constraint failed: foo.id","sqlite":{"code":19,"extended_code":1555}}},{"last_insert_id":4,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	ro, err := db.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"],[4,"fiona"]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_Query_PragmaJournal_ReadOnly(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	r, err := db.QueryStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to attempt to create table: %s", err.Error())
	}
	if exp, got := `[{"error":"attempt to change database via query operation","error_v2":{"message":"attempt to write a readonly database","sqlite":{"code":8,"extended_code":8}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// The reader can inspect journal mode but cannot change it.
	r, err = db.QueryStringStmt("PRAGMA journal_mode=DELETE")
	if err != nil {
		t.Fatalf("failed to attempt to change journaling mode: %s", err.Error())
	}
	if len(r) != 1 || r[0].GetErrorV2().GetSqlite().GetCode() != int32(sqlite3.ErrAuth) {
		t.Fatalf("expected SQLITE_AUTH changing journal mode, got %s", asJSON(r))
	}

	r, err = db.QueryStringStmt("PRAGMA journal_mode")
	if err != nil {
		t.Fatalf("failed to query journal mode: %s", err.Error())
	}
	if exp, got := `[{"columns":["journal_mode"],"types":["text"],"values":[["wal"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for journal mode query, expected %s, got %s", exp, got)
	}
}

// Test_LoadExtensionDisabled tests that loading extensions is disabled
// by default.
func Test_LoadExtensionDisabled(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	r, err := db.ExecuteStringStmt(`load_extension("foo")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}
	if exp, got := `[{"error":"near \"load_extension\": syntax error","error_v2":{"message":"near \"load_extension\": syntax error","sqlite":{"code":1,"extended_code":1}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}

// Test_DB_ReadOnlyStatements verifies that readers can query data and
// report distinct errors for writes and blocked PRAGMAs.
func Test_DB_ReadOnlyStatements(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	// Test that statements are trapped as expected as attempts to change the database on read-only
	// connections.
	expROResp := `[{"error":"attempt to change database via query operation","error_v2":{"message":"attempt to write a readonly database","sqlite":{"code":8,"extended_code":8}}}]`
	tests := []struct {
		query   string
		expResp string
	}{
		{
			query:   "SELECT * FROM foo",
			expResp: `[{"columns":["id","name"],"types":["integer","text"]}]`,
		},
		{
			query:   "CREATE TABLE temp.qux (id INTEGER NOT NULL PRIMARY KEY, name TEXT)",
			expResp: expROResp,
		},
		{
			query:   "INSERT INTO foo(name) VALUES('fiona')",
			expResp: expROResp,
		},
		{
			query:   "INSERT INTO foo(name) VALUES('fiona') RETURNING *",
			expResp: expROResp,
		},
		{
			query:   "UPDATE foo SET name='fiona' WHERE id=1",
			expResp: expROResp,
		},
		{
			query:   "DELETE FROM foo WHERE id=1",
			expResp: expROResp,
		},
		{
			query:   "CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)",
			expResp: expROResp,
		},
		{
			query:   "DROP TABLE foo",
			expResp: expROResp,
		},
		{
			query:   "PRAGMA foreign_keys = ON",
			expResp: `[{"error":"PRAGMA foreign_keys = ON is blocked by rqlite because it can cause undefined behavior","error_v2":{"message":"PRAGMA foreign_keys = ON is blocked by rqlite because it can cause undefined behavior","sqlite":{"code":23,"extended_code":23}}}]`,
		},
	}

	for _, tt := range tests {
		ro, err := db.QueryStringStmt(tt.query)
		if err != nil {
			t.Fatalf("failed to check if statement is read-only: %s", err.Error())
		}
		if got, exp := asJSON(ro), tt.expResp; got != exp {
			t.Fatalf("unexpected results for query: %s\nexp: %s\ngot: %s", tt.query, exp, got)
		}
	}
}

// Test_DB_QueryOnlyTempView verifies that a read-only connection rejects
// CREATE TEMP VIEW even after an attempt to change the query_only setting.
func Test_DB_QueryOnlyTempView(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")
	mustExecute(db, "INSERT INTO foo VALUES (1)")

	// Both query_only and the temporary view are local to one connection.
	const createView = "CREATE TEMP VIEW v AS SELECT id FROM foo"
	req := &command.Request{Statements: []*command.Statement{
		{Sql: createView},
		{Sql: "PRAGMA query_only=0"},
		{Sql: createView},
		{Sql: "SELECT id FROM temp.v"},
	}}
	rows, err := db.Query(req, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != len(req.Statements) {
		t.Fatalf("expected %d results, got %d", len(req.Statements), len(rows))
	}

	if rows[1].GetErrorV2().GetSqlite().GetCode() != int32(sqlite3.ErrAuth) {
		t.Fatalf("expected SQLITE_AUTH for PRAGMA query_only=0, got %s", asJSON(rows[1]))
	}
	for _, i := range []int{0, 2} {
		if rows[i].Error != ErrQueryWrite.Error() {
			t.Fatalf("statement %d: expected CREATE TEMP VIEW to fail with %v, got %s", i, ErrQueryWrite, asJSON(rows[i]))
		}
	}

	if exp, got := `{"error":"no such table: temp.v","error_v2":{"message":"no such table: temp.v","sqlite":{"code":1,"extended_code":1}}}`, asJSON(rows[3]); exp != got {
		t.Fatalf("expected SELECT on non-existent view to fail, exp %s, got %s", exp, got)
	}
}

// Test_DB_QueryOnlyPragma verifies that readers and writers reject all
// assignments to query_only and still report their original setting.
func Test_DB_QueryOnlyPragma(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	for _, stmt := range []string{
		"PRAGMA query_only=0",
		"PRAGMA query_only=1",
		"pragma QUERY_ONLY = OFF;",
		"PRAGMA query_only(ON)",
		`PRAGMA main."query_only" = true`,
		"PRAGMA temp.query_only('false')",
		"PRAGMA query_only = ''",
	} {
		// Read back the setting in the same request so both statements
		// run on the same connection.
		req := &command.Request{Statements: []*command.Statement{
			{Sql: stmt},
			{Sql: "PRAGMA query_only", ForceQuery: true},
		}}

		t.Run(stmt+"/reader", func(t *testing.T) {
			rows, err := db.Query(req, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 2 || rows[0].GetErrorV2().GetSqlite().GetCode() != int32(sqlite3.ErrAuth) {
				t.Fatalf("expected SQLITE_AUTH for %s, got %s", stmt, asJSON(rows))
			}
			if got := asJSON(rows[1].GetValues()); got != `[[1]]` {
				t.Fatalf("expected query_only=1, got %s", asJSON(rows[1]))
			}
		})

		t.Run(stmt+"/writer", func(t *testing.T) {
			results, err := db.Execute(req, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 2 || results[0].GetE().GetErrorV2().GetSqlite().GetCode() != int32(sqlite3.ErrAuth) {
				t.Fatalf("expected SQLITE_AUTH for %s, got %s", stmt, asJSON(results))
			}
			if got := asJSON(results[1].GetQ().GetValues()); got != `[[0]]` {
				t.Fatalf("expected query_only=0, got %s", asJSON(results[1]))
			}
		})
	}
}

func Test_DB_QueryOnlyPragma_Multi(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	for _, stmt := range []string{
		"SELECT 1; ----; PRAGMA query_only=0",
	} {
		// Read back the setting in the same request so both statements
		// run on the same connection.
		req := &command.Request{Statements: []*command.Statement{
			{Sql: stmt},
			{Sql: "PRAGMA query_only", ForceQuery: true},
		}}

		t.Run(stmt+"/reader", func(t *testing.T) {
			rows, err := db.Query(req, false)
			if err != nil {
				t.Fatal(err)
			}
			if exp, got := `[{},{"columns":["query_only"],"types":["integer"],"values":[[1]]}]`, asJSON(rows); exp != got {
				t.Fatalf("expected %s, got %s", exp, got)
			}
		})
	}
}

func Test_DB_WriteOnQueryDatabaseShouldFail(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	r, err := db.ExecuteStringStmt(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	r, err = db.ExecuteStringStmt(`INSERT INTO foo(id, name) VALUES(1, "fiona")`)
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	ro, err := db.QueryStringStmt(`INSERT INTO foo(id, name) VALUES(2, "fiona")`)
	if err != nil {
		t.Fatalf("error attempting read-only write test: %s", err)
	}
	if exp, got := `[{"error":"attempt to change database via query operation","error_v2":{"message":"attempt to write a readonly database","sqlite":{"code":8,"extended_code":8}}}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	ro, err = db.QueryStringStmt(`SELECT COUNT(*) FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[1]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_DB_StmtInfo verifies that SQLite reports result columns independently
// of write access and identifies EXPLAIN even when it describes a write.
func Test_DB_StmtInfo(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, `CREATE TABLE foo (id INTEGER PRIMARY KEY)`)

	for _, tt := range []struct {
		sql  string
		want StmtInfo
	}{
		{`SELECT * FROM foo`, StmtInfo{ReadOnly: true, ReturnsRows: true}},
		{`INSERT INTO foo VALUES (?)`, StmtInfo{}},
		{`DELETE FROM foo WHERE 0 RETURNING id`, StmtInfo{ReturnsRows: true}},
		{`EXPLAIN UPDATE foo SET id = ?`, StmtInfo{ReturnsRows: true, Explain: true}},
		{`EXPLAIN QUERY PLAN SELECT * FROM foo`, StmtInfo{ReadOnly: true, ReturnsRows: true, Explain: true}},
	} {
		got, err := db.StmtInfo(tt.sql)
		if err != nil {
			t.Fatalf("StmtInfo(%q): %v", tt.sql, err)
		}
		if got != tt.want {
			t.Errorf("StmtInfo(%q) = %+v, want %+v", tt.sql, got, tt.want)
		}
	}
}

func Test_DB_StmtReadOnly(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	r, err := db.ExecuteStringStmt(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	tests := []struct {
		name string
		sql  string
		ro   bool
		err  error
	}{
		{
			name: "CREATE TABLE statement",
			sql:  "CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)",
			err:  errors.New(`table foo already exists`),
		},
		{
			name: "CREATE TABLE statement",
			sql:  "CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)",
			ro:   false,
		},
		{
			name: "SELECT statement",
			sql:  "SELECT * FROM foo",
			ro:   true,
		},
		{
			name: "SELECT statement",
			sql:  "SELECT * FROM non_existent_table",
			err:  errors.New(`no such table: non_existent_table`),
		},
		{
			name: "INSERT statement",
			sql:  "INSERT INTO foo VALUES (1, 'test')",
			ro:   false,
		},
		{
			name: "UPDATE statement",
			sql:  "UPDATE foo SET name='test' WHERE id=1",
			ro:   false,
		},
		{
			name: "DELETE statement",
			sql:  "DELETE FROM foo WHERE id=1",
			ro:   false,
		},
		{
			name: "SELECT statement with positional parameters",
			sql:  "SELECT * FROM foo WHERE id = ?",
			ro:   true,
		},
		{
			name: "SELECT statement with named parameters",
			sql:  "SELECT * FROM foo WHERE id = @id AND name = @name",
			ro:   true,
		},
		{
			name: "INSERT statement with positional parameters",
			sql:  "INSERT INTO foo VALUES (?, ?)",
			ro:   false,
		},
		{
			name: "INSERT statement with named parameters",
			sql:  "INSERT INTO foo VALUES (@id, @name)",
			ro:   false,
		},
		{
			name: "WITH clause, read-only",
			sql:  "WITH bar AS (SELECT * FROM foo WHERE id = ?) SELECT * FROM bar",
			ro:   true,
		},
		{
			name: "WITH clause, not read-only",
			sql:  "WITH bar AS (SELECT * FROM foo WHERE id = ?) DELETE FROM foo WHERE id IN (SELECT id FROM bar)",
			ro:   false,
		},
		{
			name: "Invalid statement",
			sql:  "INVALID SQL STATEMENT",
			err:  errors.New(`near "INVALID": syntax error`),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			readOnly, err := db.StmtReadOnly(tt.sql)

			// Check if error is as expected
			if err != nil && tt.err == nil {
				t.Fatalf("unexpected error: got %v", err)
			} else if err == nil && tt.err != nil {
				t.Fatalf("expected error: got nil")
			} else if err != nil && tt.err != nil && err.Error() != tt.err.Error() {
				t.Fatalf("unexpected error: expected %v, got %v", tt.err, err)
			}

			// Check if result is as expected
			if readOnly != tt.ro {
				t.Fatalf("unexpected readOnly: expected %v, got %v", tt.ro, readOnly)
			}
		})
	}
}

// Test_AttachAndVacuumInto checks that no connection can attach a database
// file, nor write the database out to one with VACUUM INTO, however the
// filename is supplied, and that a plain VACUUM still works.
//
// Each statement is run against the writer, as an execute and as a unified
// request, and against a reader, as a query. SQLite considers ATTACH a
// read-only statement, so a reader's mode alone does not stop it.
func Test_AttachAndVacuumInto(t *testing.T) {
	const (
		// ATTACH of a file is refused when the statement is prepared.
		notAuthorized = "not authorized"

		// VACUUM INTO is refused when it runs and goes to attach its
		// output file.
		authDenied = "authorization denied"

		// A reader cannot attach anything at all, not even the temporary
		// database a VACUUM needs.
		attachLimit = "too many attached databases - max 0"
	)

	// existing is a database a statement might try to read from, and
	// target is a path a statement might try to create a database at.
	other, existing := mustCreateOnDiskDatabaseWAL(t)
	mustExecute(other, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")
	mustExecute(other, "INSERT INTO foo VALUES (1)")
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "target.db")

	text := func(s string) []*command.Parameter {
		return []*command.Parameter{{Value: &command.Parameter_S{S: s}}}
	}

	tests := []struct {
		name   string
		sql    string
		params []*command.Parameter
		writer string // Expected error from the writer, empty for none.
		reader string // Expected error from a reader, empty for none.
	}{
		{
			name:   "attach existing file",
			sql:    fmt.Sprintf("ATTACH DATABASE '%s' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach existing file without DATABASE keyword",
			sql:    fmt.Sprintf("ATTACH '%s' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach existing file read-only by URI",
			sql:    fmt.Sprintf("ATTACH DATABASE 'file:%s?mode=ro' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach new file",
			sql:    fmt.Sprintf("ATTACH DATABASE '%s' AS other", target),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach new file with double-quoted name",
			sql:    fmt.Sprintf(`ATTACH DATABASE "%s" AS other`, target),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach in-memory database",
			sql:    "ATTACH DATABASE ':memory:' AS other",
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach file named by parameter",
			sql:    "ATTACH DATABASE ? AS other",
			params: text(existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			// The value of a parameter is not known when the statement
			// is prepared, so even an empty one is refused.
			name:   "attach empty filename by parameter",
			sql:    "ATTACH DATABASE ? AS other",
			params: text(""),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach file named by expression",
			sql:    fmt.Sprintf("ATTACH DATABASE '%s' || '' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach NULL filename",
			sql:    "ATTACH DATABASE NULL AS other",
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			// The empty filename names a private temporary database,
			// not a file a statement can choose. It is what a VACUUM
			// attaches, so it cannot be refused on the writer.
			name:   "attach temporary database",
			sql:    "ATTACH DATABASE '' AS other",
			reader: attachLimit,
		},
		{
			name:   "vacuum",
			sql:    "VACUUM",
			reader: attachLimit,
		},
		{
			name:   "vacuum main",
			sql:    "VACUUM main",
			reader: attachLimit,
		},
		{
			name:   "vacuum into new file",
			sql:    fmt.Sprintf("VACUUM INTO '%s'", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum main into new file",
			sql:    fmt.Sprintf("VACUUM main INTO '%s'", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into new file by URI",
			sql:    fmt.Sprintf("VACUUM INTO 'file:%s'", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into file named by parameter",
			sql:    "VACUUM INTO ?",
			params: text(target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into file named by expression",
			sql:    fmt.Sprintf("VACUUM INTO '%s' || ''", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into in-memory database",
			sql:    "VACUUM INTO ':memory:'",
			writer: authDenied,
			reader: authDenied,
		},
		{
			// The copy goes to a private temporary database, which is
			// then discarded, so nothing is written anywhere.
			name:   "vacuum into temporary database",
			sql:    "VACUUM INTO ''",
			reader: attachLimit,
		},
	}

	// Each way of running a statement returns the statement's error, if any.
	type runFn func(db *DB, req *command.Request) (string, error)
	execute := func(db *DB, req *command.Request) (string, error) {
		r, err := db.Execute(req, false)
		if err != nil {
			return "", err
		}
		if len(r) != 1 {
			return "", fmt.Errorf("expected 1 result, got %d", len(r))
		}
		return r[0].GetE().GetError(), nil
	}
	request := func(db *DB, req *command.Request) (string, error) {
		r, err := db.Request(req, false)
		if err != nil {
			return "", err
		}
		if len(r) != 1 {
			return "", fmt.Errorf("expected 1 result, got %d", len(r))
		}
		if e := r[0].GetE(); e != nil {
			return e.GetError(), nil
		}
		return r[0].GetQ().GetError(), nil
	}
	query := func(db *DB, req *command.Request) (string, error) {
		r, err := db.Query(req, false)
		if err != nil {
			return "", err
		}
		if len(r) != 1 {
			return "", fmt.Errorf("expected 1 result, got %d", len(r))
		}
		return r[0].GetError(), nil
	}

	for _, tt := range tests {
		for _, via := range []struct {
			name string
			run  runFn
			exp  string
		}{
			{"execute", execute, tt.writer},
			{"request", request, tt.writer},
			{"query", query, tt.reader},
		} {
			t.Run(tt.name+"/"+via.name, func(t *testing.T) {
				db, _ := mustCreateOnDiskDatabaseWAL(t)

				// A statement which gets through must not fail the cases
				// which follow it, so remove anything it created once the
				// database is closed.
				defer fsutil.Remove(target)
				defer db.Close()
				mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")
				mustExecute(db, "INSERT INTO foo VALUES (1)")

				got, err := via.run(db, &command.Request{
					Statements: []*command.Statement{
						{Sql: tt.sql, Parameters: tt.params},
					},
				})
				if err != nil {
					t.Fatalf("%s: %s", tt.sql, err)
				}
				if got != via.exp {
					t.Fatalf("%s: expected error %q, got %q", tt.sql, via.exp, got)
				}

				// Whatever the outcome, no file was created and the
				// database is still there to be read.
				if fsutil.PathExists(target) {
					t.Fatalf("%s: file created at %s", tt.sql, target)
				}
				rows := mustQuery(db, "SELECT COUNT(*) FROM foo")
				if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[1]]}]`, asJSON(rows); exp != got {
					t.Fatalf("%s: expected %s, got %s", tt.sql, exp, got)
				}
			})
		}
	}
}

// Test_Readers_CannotDetach checks that a query cannot detach the main
// database, or anything else, from a reader connection. SQLite itself
// refuses to detach main and temp, and nothing else is ever attached.
func Test_Readers_CannotDetach(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")

	for _, tt := range []struct {
		sql string
		exp string
	}{
		{"DETACH DATABASE main", "cannot detach database main"},
		// The temp database is not opened until it is used, so SQLite
		// does not even find it.
		{"DETACH DATABASE temp", "no such database: temp"},
		{"DETACH DATABASE other", "no such database: other"},
	} {
		rows := mustQuery(db, tt.sql)
		if got := rows[0].Error; got != tt.exp {
			t.Fatalf("%s: expected error %q, got %q", tt.sql, tt.exp, got)
		}
	}

	// The main database is still there to be read.
	rows := mustQuery(db, "SELECT COUNT(*) FROM foo")
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[0]]}]`, asJSON(rows); exp != got {
		t.Fatalf("after detach attempts: expected %s, got %s", exp, got)
	}
}

func mustSetupDBForTimeoutTests(t *testing.T, n int) (*DB, string) {
	db, path := mustCreateOnDiskDatabase(t)

	req := &command.Request{
		Statements: []*command.Statement{
			{
				Sql: `CREATE TABLE IF NOT EXISTS test_table (
					key1      VARCHAR(64) PRIMARY KEY,
					key_id    VARCHAR(64) NOT NULL,
					key2      VARCHAR(64) NOT NULL,
					key3      VARCHAR(64) NOT NULL,
					key4      VARCHAR(64) NOT NULL,
					key5      VARCHAR(64) NOT NULL,
					key6      VARCHAR(64) NOT NULL,
					data      BLOB        NOT NULL
				);`,
			},
		},
	}

	for i := range n {
		args := []any{
			random.String(),
			fmt.Sprint(i),
			random.String(),
			random.String(),
			random.String(),
			random.String(),
			random.String(),
			random.String(),
		}
		req.Statements = append(req.Statements, &command.Statement{
			Sql: fmt.Sprintf(`INSERT INTO test_table
			(key1, key_id, key2, key3, key4, key5, key6, data)
			VALUES
			(%q, %q, %q, %q, %q, %q, %q, %q);`, args...),
		})
	}

	// Insert the records, and confirm that they were inserted.
	_, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	qr, err := db.QueryStringStmt("SELECT COUNT(*) FROM test_table")
	if err != nil {
		t.Fatalf("error counting rows: %s", err.Error())
	}
	if want, got := fmt.Sprintf(`[{"columns":["COUNT(*)"],"types":["integer"],"values":[[%d]]}]`, n), asJSON(qr); want != got {
		t.Fatalf("want response %s, got %s", want, got)
	}
	return db, path
}

func Test_ExecShouldTimeout(t *testing.T) {
	if isAppveyor() {
		// https://ci.appveyor.com/project/otoolep/rqlite/builds/50289450
		t.Skip("skipping test on Appveyor")
	}
	db, _ := mustSetupDBForTimeoutTests(t, 7500)
	defer db.Close()

	// Execute a query, using a timeout that is enough to get the timeout error
	// the test wants.
	//
	// Where the timeout surfaces depends on where the deadline expires:
	// - Inside ExecContext (during query execution) → the SQLite per-row
	// interrupt callback catches it and turns it into a per-statement error.
	// Top-level err is nil, and r[0].GetE().GetError() contains ErrExecuteTimeout.
	// This is what the test expects.
	// - Earlier — while borrowing the writer connection → database/sql returns
	// context.DeadlineExceeded directly. Top-level err != nil, no per-statement
	// error wrapping.
	//
	// 100µs is well under typical Go scheduling jitter on a busy machine. If
	// acquiring a conn from the pool takes longer than 100µs (idle conn already
	// in use, lock contention, GC pause, etc.), the context expires before SQLite
	// even sees the query, and you get the raw context deadline exceeded from Conn().
	q := `
INSERT INTO test_table (key1, key_id, key2, key3, key4, key5, key6, data)
SELECT t1.key1 || t2.key1, t1.key_id || t2.key_id, t1.key2 || t2.key2, t1.key3 || t2.key3, t1.key4 || t2.key4, t1.key5 || t2.key5, t1.key6 || t2.key6, t1.data || t2.data
FROM test_table t1 LEFT OUTER JOIN test_table t2`
	r, err := db.ExecuteStringStmtWithTimeout(q, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to execute: %s", err.Error())
	}

	if len(r) != 1 {
		t.Fatalf("expected one result, got %d: %s", len(r), asJSON(r))
	}

	res := r[0]
	if !strings.Contains(res.GetE().GetError(), ErrExecuteTimeout.Error()) {
		t.Fatalf("expected execute timeout, got %s", asJSON(res))
	}
	// A timeout is not a SQLite error, so the structured error carries the
	// message but no SQLite codes.
	if e := res.GetE().GetErrorV2(); e.GetMessage() != res.GetE().GetError() || e.GetSqlite() != nil {
		t.Fatalf("unexpected structured error for a timeout: %v", e)
	}
}

func Test_QueryShouldTimeout(t *testing.T) {
	db, _ := mustSetupDBForTimeoutTests(t, 5000)
	defer db.Close()

	q := `SELECT key1, key_id, key2, key3, key4, key5, key6, data
	FROM test_table
	ORDER BY key2 ASC`

	// Without tx....
	r, err := db.QueryStringStmtWithTimeout(q, false, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to run query: %s", err.Error())
	}
	if len(r) != 1 {
		t.Fatalf("expected one result, got %d: %s", len(r), asJSON(r))
	}
	res := r[0]
	if !strings.Contains(res.Error, ErrQueryTimeout.Error()) {
		t.Fatalf("expected query timeout, got %s", res.Error)
	}

	// ... and with tx
	r, err = db.QueryStringStmtWithTimeout(q, true, 1*time.Millisecond)
	if err != nil {
		if !strings.Contains(err.Error(), "context deadline exceeded") &&
			!strings.Contains(err.Error(), "transaction has already been committed or rolled back") {
			t.Fatalf("failed to run query: %s", err.Error())
		}
	} else {
		if len(r) != 1 {
			t.Fatalf("expected one result, got %d: %s", len(r), asJSON(r))
		}
		res = r[0]
		if !strings.Contains(res.Error, ErrQueryTimeout.Error()) {
			t.Fatalf("expected query timeout, got %s", res.Error)
		}
	}
}

func Test_RequestShouldTimeout(t *testing.T) {
	db, _ := mustSetupDBForTimeoutTests(t, 5000)
	defer db.Close()

	q := `SELECT key1, key_id, key2, key3, key4, key5, key6, data
	FROM test_table
	ORDER BY key2 ASC`
	res, err := db.RequestStringStmtsWithTimeout([]string{q}, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to run query: %s", err.Error())
	}

	if len(res) != 1 {
		t.Fatalf("expected one result, got %d: %s", len(res), asJSON(res))
	}

	r := res[0]
	if !strings.Contains(r.GetQ().Error, ErrQueryTimeout.Error()) {
		t.Fatalf("expected context.DeadlineExceeded, got %s", r.GetQ().Error)
	}
}

// Test_TransactionTimeout_AutoCheckpointDisabled tests that automatic
// checkpointing remains disabled if a transaction times out, since that can
// cause database/sql to discard the single read-write connection and open a
// replacement.
//
// database/sql only discards the connection if its goroutine watching the
// transaction's context wins a race with DB closing the connection, so the
// test repeatedly times out transactions to make that happen.
func Test_TransactionTimeout_AutoCheckpointDisabled(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")

	req := timeoutTransactionRequest()
	for i := 0; i < 5000; i++ {
		db.Execute(req, false)
		if n, err := db.GetCheckpointing(); err != nil || n != 0 {
			t.Fatalf("autocheckpointing after %d timed-out transactions: got %d, error %v, want 0", i+1, n, err)
		}
	}
}

// Test_TransactionTimeout_HooksRetained tests that configured hooks remain in
// place if a transaction times out, since the hooks are installed on every
// connection opened, including any replacement.
// See Test_TransactionTimeout_AutoCheckpointDisabled for why the test
// repeatedly times out transactions.
func Test_TransactionTimeout_HooksRetained(t *testing.T) {
	var commits int
	cfg := NewConfig(ConnConfig{
		CommitHook: func(*sqlite3.SQLiteConn) bool {
			commits++
			return true
		},
	}, true)
	path := mustTempPath(t)
	db, err := OpenWithConfig(path, cfg)
	if err != nil {
		t.Fatalf("failed to open database: %s", err)
	}
	defer db.Close()
	mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")

	req := timeoutTransactionRequest()
	for i := 0; i < 5000; i++ {
		db.Execute(req, false)
		commits = 0
		mustExecute(db, "INSERT INTO foo VALUES (NULL)")
		if commits != 1 {
			t.Fatalf("commit hook calls after %d timed-out transactions: got %d, want 1", i+1, commits)
		}
	}
}

// timeoutTransactionRequest returns a transaction which will not complete
// before its timeout expires.
func timeoutTransactionRequest() *command.Request {
	req := &command.Request{
		Transaction: true,
		DbTimeout:   int64(20 * time.Microsecond),
		Statements:  make([]*command.Statement, 100),
	}
	for i := range req.Statements {
		req.Statements[i] = &command.Statement{Sql: "INSERT INTO foo VALUES (NULL)"}
	}
	return req
}

func isAppveyor() bool {
	return os.Getenv("APPVEYOR") != ""
}

func Test_ConcurrentQueries(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	r, err := db.ExecuteStringStmt(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	for i := range 5000 {
		r, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
		if err != nil {
			t.Fatalf("failed to insert record: %s", err.Error())
		}
		if exp, got := fmt.Sprintf(`[{"last_insert_id":%d,"rows_affected":1}]`, i+1), asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}

	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			ro, err := db.QueryStringStmt(`SELECT COUNT(*) FROM foo`)
			if err != nil {
				t.Logf("failed to query table: %s", err.Error())
			}
			if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[5000]]}]`, asJSON(ro); exp != got {
				t.Logf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
			}
		})
	}
	wg.Wait()
}

// Test_ParallelOperationsInMemory runs multiple accesses concurrently, ensuring
// that correct results are returned in every goroutine. It's not 100% that this
// test would bring out a bug, but it's almost 100%.
//
// See https://github.com/mattn/go-sqlite3/issues/959#issuecomment-890283264
func Test_ParallelOperationsInMemory(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	if _, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	if _, err := db.ExecuteStringStmt("CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	if _, err := db.ExecuteStringStmt("CREATE TABLE qux (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	// Confirm schema is as expected, when checked from same goroutine.
	if rows, err := db.QueryStringStmt(`SELECT sql FROM sqlite_master`); err != nil {
		t.Fatalf("failed to query for schema after creation: %s", err.Error())
	} else {
		if exp, got := `[{"columns":["sql"],"types":["text"],"values":[["CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE qux (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"]]}]`, asJSON(rows); exp != got {
			t.Fatalf("schema not as expected during after creation, exp %s, got %s", exp, got)
		}
	}

	var exWg sync.WaitGroup
	exWg.Add(3)

	foo := make(chan time.Time)
	bar := make(chan time.Time)
	qux := make(chan time.Time)
	done := make(chan bool)

	ticker := time.NewTicker(1 * time.Millisecond)
	go func() {
		for {
			select {
			case t := <-ticker.C:
				foo <- t
				bar <- t
				qux <- t
			case <-done:
				close(foo)
				close(bar)
				close(qux)
				return
			}
		}
	}()

	go func() {
		defer exWg.Done()
		for range foo {
			if _, err := db.ExecuteStringStmt(`INSERT INTO foo(id, name) VALUES(1, "fiona")`); err != nil {
				t.Logf("failed to insert records into foo: %s", err.Error())
			}
		}
	}()
	go func() {
		defer exWg.Done()
		for range bar {
			if _, err := db.ExecuteStringStmt(`INSERT INTO bar(id, name) VALUES(1, "fiona")`); err != nil {
				t.Logf("failed to insert records into bar: %s", err.Error())
			}
		}
	}()
	go func() {
		defer exWg.Done()
		for range qux {
			if _, err := db.ExecuteStringStmt(`INSERT INTO qux(id, name) VALUES(1, "fiona")`); err != nil {
				t.Logf("failed to insert records into qux: %s", err.Error())
			}
		}
	}()

	var qWg sync.WaitGroup
	qWg.Add(3)
	for i := range 3 {
		go func(j int) {
			defer qWg.Done()
			var n int
			for {
				if rows, err := db.QueryStringStmt(`SELECT sql FROM sqlite_master`); err != nil {
					t.Logf("failed to query for schema during goroutine %d execution: %s", j, err.Error())
				} else {
					n++
					if exp, got := `[{"columns":["sql"],"types":["text"],"values":[["CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE qux (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"]]}]`, asJSON(rows); exp != got {
						t.Logf("schema not as expected during goroutine execution, exp %s, got %s, after %d queries", exp, got, n)
					}
				}
				if n == 500000 {
					break
				}
			}
		}(i)
	}
	qWg.Wait()

	close(done)
	exWg.Wait()
}

// Test_AcquireWriter_Exclusive tests that a held writer connection keeps
// every other write waiting until it is released, while reads carry on,
// since reads come from the reader pool.
func Test_AcquireWriter_Exclusive(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	mustExecute(db, `CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)

	ctx := context.Background()
	conn, err := db.AcquireWriter(ctx)
	if err != nil {
		t.Fatalf("failed to acquire writer: %s", err)
	}

	// Open a transaction on the held connection and write inside it.
	if _, err := conn.Execute(ctx, &command.Request{Statements: []*command.Statement{
		{Sql: "BEGIN"},
		{Sql: `INSERT INTO foo(name) VALUES('fiona')`},
	}}, false); err != nil {
		t.Fatalf("failed to write on held writer: %s", err)
	}

	// A query does not need the writer, so it completes, and it does not
	// see the uncommitted write.
	rows, err := db.QueryStringStmt("SELECT COUNT(*) FROM foo")
	if err != nil {
		t.Fatalf("query failed while writer held: %s", err)
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[0]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// A write needs the writer, so it waits until the connection is released.
	done := make(chan error, 1)
	go func() {
		_, err := db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES('declan')`)
		done <- err
	}()
	select {
	case <-done:
		t.Fatalf("execute completed while writer held")
	case <-time.After(250 * time.Millisecond):
	}

	if _, err := conn.Execute(ctx, &command.Request{Statements: []*command.Statement{
		{Sql: "COMMIT"},
	}}, false); err != nil {
		t.Fatalf("failed to commit on held writer: %s", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("failed to release writer: %s", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("execute failed after writer released: %s", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("execute did not complete after writer released")
	}

	rows, err = db.QueryStringStmt("SELECT COUNT(*) FROM foo")
	if err != nil {
		t.Fatalf("query failed: %s", err)
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[2]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}
