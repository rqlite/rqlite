package http

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/auth"
	"github.com/rqlite/rqlite/v10/monitor"
)

type mockHistoryReader struct {
	samples []monitor.Sample
	lookup  func(time.Time) (monitor.Sample, bool)
}

func (m *mockHistoryReader) All() []monitor.Sample {
	return m.samples
}

func (m *mockHistoryReader) AtOrBefore(at time.Time) (monitor.Sample, bool) {
	return m.lookup(at)
}

func Test_History(t *testing.T) {
	t1 := time.Date(2026, 12, 12, 12, 0, 0, 123, time.UTC)
	t2 := t1.Add(10 * time.Second)
	first := monitor.Sample{Timestamp: t1, Values: map[string]map[string]any{"http": {"queries": int64(9007199254740993)}}}
	second := monitor.Sample{Timestamp: t2, Values: map[string]map[string]any{}, Errors: map[string]string{"http": "unavailable"}}
	cred := &mockCredentialStore{aaFunc: func(user, pass, perm string) bool {
		return user == "reader" && pass == "pass" && perm == auth.PermStatus
	}}
	s := New("", nil, nil, nil, cred)
	s.History = &mockHistoryReader{
		samples: []monitor.Sample{first, second},
		lookup: func(at time.Time) (monitor.Sample, bool) {
			want := t1.Add(time.Second)
			if !at.Equal(want) {
				t.Fatalf("history lookup time = %v, want %v", at, want)
			}
			return first, true
		},
	}
	const firstJSON = `{"timestamp":"2026-12-12T12:00:00.000000123Z","values":{"http":{"queries":9007199254740993}}}`
	const secondJSON = `{"timestamp":"2026-12-12T12:00:10.000000123Z","values":{},"errors":{"http":"unavailable"}}`
	query := url.Values{"at": {"2026-12-12T13:00:01.000000123+01:00"}}
	for _, tc := range []struct{ path, want string }{
		{"/debug/history", "[" + firstJSON + "," + secondJSON + "]"},
		{"/debug/history?" + query.Encode(), firstJSON},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		req.SetBasicAuth("reader", "pass")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, req)
		if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != tc.want {
			t.Errorf("%s returned %d %s, want 200 %s", tc.path, w.Code, w.Body, tc.want)
		}
		if ct := w.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Errorf("Content-Type = %q", ct)
		}
	}
}

func Test_HistoryEmptyAndErrors(t *testing.T) {
	empty := &mockHistoryReader{
		samples: []monitor.Sample{},
		lookup:  func(time.Time) (monitor.Sample, bool) { return monitor.Sample{}, false },
	}
	for _, tc := range []struct {
		name   string
		method string
		path   string
		reader HistoryReader
		status int
	}{
		{"empty", http.MethodGet, "/debug/history", empty, http.StatusOK},
		{"no matching sample", http.MethodGet, "/debug/history?at=2026-12-12T00:00:00Z", empty, http.StatusNotFound},
		{"empty timestamp", http.MethodGet, "/debug/history?at=", empty, http.StatusBadRequest},
		{"bad timestamp", http.MethodGet, "/debug/history?at=yesterday", empty, http.StatusBadRequest},
		{"wrong method", http.MethodPost, "/debug/history", empty, http.StatusMethodNotAllowed},
		{"unavailable", http.MethodGet, "/debug/history", nil, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := New("", nil, nil, nil, nil)
			s.History = tc.reader
			w := httptest.NewRecorder()
			s.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
			if w.Code != tc.status {
				t.Fatalf("got %d %s, want %d", w.Code, w.Body, tc.status)
			}
			if tc.status == http.StatusOK && strings.TrimSpace(w.Body.String()) != "[]" {
				t.Errorf("empty history returned %s", w.Body)
			}
		})
	}
}
