package http

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/proxy"
)

func Test_SQLTextPinsEveryStatement(t *testing.T) {
	for _, path := range []string{"/db/execute", "/db/execute?noparse", "/db/load", "/db/load?noparse"} {
		t.Run(path, func(t *testing.T) {
			// Slow each INSERT so that accidentally unpinning between the SQL
			// statements would store a visibly different time.
			cfg := db.NewConfig(db.ConnConfig{UpdateHook: func(*command.UpdateHookEvent) error {
				time.Sleep(20 * time.Millisecond)
				return nil
			}}, true)
			database, err := db.OpenWithConfig(t.TempDir()+"/test.db", cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer database.Close()
			var req *command.Request
			m := &MockStore{leaderAddr: "foo:1234"}
			m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
				req = er.Request
				// The HTTP timestamp must survive a delay before execution too.
				time.Sleep(20 * time.Millisecond)
				rows, err := database.Execute(req, false)
				return rows, 0, err
			}
			c := &mockClusterService{}
			s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
			body := `CREATE TABLE foo (id INTEGER PRIMARY KEY, ts TEXT DEFAULT (datetime('subsec')));
				INSERT INTO foo(id) VALUES(1); INSERT INTO foo(id) VALUES(2);`
			r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			r.Header.Set("Content-Type", "text/plain")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
			}
			if req == nil || !req.PinTime || len(req.Statements) != 1 || req.Statements[0].Sql != body {
				t.Fatalf("expected one pinned SQL-text statement, got %v", req)
			}
			ts := req.Statements[0].GetTimestamp().GetUnixNano()
			if ts == 0 {
				t.Fatal("SQL text was not stamped")
			}
			rows, err := database.QueryStringStmt("SELECT id, ts FROM foo ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].Error != "" || len(rows[0].Values) != 2 {
				t.Fatalf("SQL text did not execute completely: %v; HTTP response: %s", rows, w.Body.String())
			}
			want := time.Unix(0, ts).UTC().Format("2006-01-02 15:04:05.000")
			for i, row := range rows[0].Values {
				if row.Parameters[0].GetI() != int64(i+1) || row.Parameters[1].GetS() != want {
					t.Fatalf("row %d did not use the HTTP timestamp %s: %v", i, want, row)
				}
			}
			if got := w.Body.String(); strings.Contains(got, `"error"`) {
				t.Fatalf("SQL text returned an error: %s", got)
			}
		})
	}
}
