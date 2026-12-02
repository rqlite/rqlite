package http

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/proxy"
)

func Test_QueuedBatchPreservesStatementTimes(t *testing.T) {
	for _, tx := range []bool{false, true} {
		t.Run(fmt.Sprintf("tx=%t", tx), func(t *testing.T) {
			database, err := db.Open(t.TempDir()+"/test.db", false, true)
			if err != nil {
				t.Fatal(err)
			}
			defer database.Close()
			if _, err := database.ExecuteStringStmt(`CREATE TABLE foo (id INTEGER PRIMARY KEY, ts TEXT DEFAULT (datetime('subsec')))`); err != nil {
				t.Fatal(err)
			}
			captured := make(chan *command.ExecuteRequest, 1)
			finished := make(chan error, 1)
			m := &MockStore{leaderAddr: "foo:1234"}
			m.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
				captured <- er
				time.Sleep(20 * time.Millisecond)
				results, err := database.Execute(er.Request, false)
				finished <- err
				return results, 0, err
			}
			c := &mockClusterService{}
			s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
			s.DefaultQueueBatchSz = 2
			s.DefaultQueueTimeout = 0 // Only flush when both HTTP requests arrive.
			s.DefaultQueueTx = tx
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			var before, after [2]int64
			for i := range 2 {
				if i == 1 {
					select {
					case <-captured:
						t.Fatal("first HTTP request executed before the batch was full")
					default:
					}
					// Separate the requests by more than SQLite's millisecond precision.
					time.Sleep(10 * time.Millisecond)
				}
				body := fmt.Sprintf(`["INSERT INTO foo(id) VALUES(%d)"]`, i+1)
				r := httptest.NewRequest(http.MethodPost, "/db/execute?queue&norwtime&noparse", strings.NewReader(body))
				r.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				before[i] = time.Now().UnixNano()
				s.ServeHTTP(w, r)
				after[i] = time.Now().UnixNano()
				if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"sequence_number":`) || strings.Contains(w.Body.String(), `"error"`) {
					t.Fatalf("queued HTTP request failed: %d %s", w.Code, w.Body.String())
				}
			}
			var req *command.Request
			select {
			case er := <-captured:
				req = er.Request
			case <-time.After(5 * time.Second):
				t.Fatal("batch did not reach the Store")
			}
			if !req.PinTime || req.Transaction != tx || len(req.Statements) != 2 {
				t.Fatalf("unexpected batch: %v", req)
			}
			var times [2]time.Time
			for i, stmt := range req.Statements {
				ns := stmt.GetTimestamp().GetUnixNano()
				if ns < before[i] || ns > after[i] {
					t.Fatalf("statement %d lost its HTTP timestamp: %d outside [%d, %d]", i, ns, before[i], after[i])
				}
				times[i] = time.Unix(0, ns)
			}
			if times[0].UnixMilli() == times[1].UnixMilli() {
				t.Fatal("test requests must have distinct millisecond timestamps")
			}
			select {
			case err := <-finished:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("batch did not finish executing")
			}
			rows, err := database.QueryStringStmt("SELECT id, ts FROM foo ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].Error != "" || len(rows[0].Values) != 2 {
				t.Fatalf("queued statements did not execute: %v", rows)
			}
			for i, row := range rows[0].Values {
				want := times[i].UTC().Format("2006-01-02 15:04:05.000")
				if row.Parameters[0].GetI() != int64(i+1) || row.Parameters[1].GetS() != want {
					t.Fatalf("statement %d did not execute at its own timestamp %s: %v", i, want, row)
				}
			}
		})
	}
}
