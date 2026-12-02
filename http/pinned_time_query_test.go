package http

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/proxy"
)

func Test_QueryTimeBehaviorUnchanged(t *testing.T) {
	const query = "SELECT datetime('now', 'subsec')"
	for _, level := range []string{"none", "weak", "linearizable", "strong", "auto"} {
		for _, flags := range []string{"", "&norwtime", "&noparse"} {
			t.Run(level+flags, func(t *testing.T) {
				var got *command.QueryRequest
				m := &MockStore{}
				m.queryFn = func(qr *command.QueryRequest) ([]*command.QueryRows, uint64, error) {
					got = qr
					return nil, 0, nil
				}
				c := &mockClusterService{}
				s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
				r := httptest.NewRequest(http.MethodPost, "/db/query?level="+level+flags, strings.NewReader(`["`+query+`"]`))
				r.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				s.ServeHTTP(w, r)
				if w.Code != http.StatusOK || got == nil {
					t.Fatalf("query did not reach the Store: %d %s", w.Code, w.Body.String())
				}
				if got.Request.PinTime {
					t.Fatal("/db/query enabled time pinning")
				}
				stmt := got.Request.Statements[0]
				if stmt.GetTimestamp().GetUnixNano() == 0 {
					t.Fatal("JSON query parser did not stamp the statement")
				}
				if level == "strong" && flags == "" {
					if stmt.Sql == query || strings.Contains(stmt.Sql, "'now'") {
						t.Fatalf("strong query lost existing time rewriting: %s", stmt.Sql)
					}
				} else if stmt.Sql != query {
					t.Fatalf("query unexpectedly rewritten: %s", stmt.Sql)
				}
			})
		}
	}
}

func Test_ReadOnlyStrongRequestPinsTime(t *testing.T) {
	const query = "SELECT datetime('now', 'subsec')"
	for _, flags := range []string{"", "&norwtime", "&noparse", "&noparse&norwtime"} {
		t.Run("strong"+flags, func(t *testing.T) {
			var got *command.ExecuteQueryRequest
			m := &MockStore{}
			m.requestFn = func(req *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
				got = req
				return nil, 0, 0, nil
			}
			c := &mockClusterService{}
			s := New("127.0.0.1:0", m, c, proxy.New(m, c), nil)
			r := httptest.NewRequest(http.MethodPost, "/db/request?level=strong"+flags, strings.NewReader(`["`+query+`"]`))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusOK || got == nil {
				t.Fatalf("request did not reach the Store: %d %s", w.Code, w.Body.String())
			}
			if got.Level != command.ConsistencyLevel_STRONG || got.Request.PinTime != !strings.Contains(flags, "norwtime") {
				t.Fatalf("incorrect request options: %v", got)
			}
			stmt := got.Request.Statements[0]
			if stmt.Sql != query || stmt.GetTimestamp().GetUnixNano() == 0 {
				t.Fatalf("expected a stamped, unmodified SELECT: %v", stmt)
			}
		})
	}
}
