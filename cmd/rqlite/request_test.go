package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	cl "github.com/rqlite/rqlite/v10/cmd/rqlite/http"
)

func TestRequestWithClient_RedirectPreservesSQL(t *testing.T) {
	const sql = "INSERT INTO foo VALUES ('hello')"
	want := makeJSONBody(sql)
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if r.Method != http.MethodPost || string(body) != want {
			t.Errorf("leader received %s %q, want POST %q", r.Method, body, want)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		io.WriteString(w, `{"results":[{"rows_affected":1}]}`)
	}))
	defer leader.Close()
	follower := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
		}
		http.Redirect(w, r, leader.URL+r.URL.RequestURI(), http.StatusMovedPermanently)
	}))
	defer follower.Close()
	u, err := url.Parse(follower.URL)
	if err != nil {
		t.Fatal(err)
	}
	httpClient := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	client := cl.NewClient(httpClient, []string{u.Host})
	var output bytes.Buffer
	if err := requestWithClient(&output, client, false, false, false, "", sql); err != nil {
		t.Fatal(err)
	}
	if got := output.String(); got != "1 row affected\n" {
		t.Fatalf("unexpected output %q", got)
	}
}

func TestUnifiedResult_isQueryResult(t *testing.T) {
	tests := []struct {
		name     string
		result   unifiedResult
		expected bool
	}{
		{
			name: "query result with columns",
			result: unifiedResult{
				TableData: TableData{
					Columns: []string{"id", "name"},
					Types:   []string{"integer", "text"},
					Values:  [][]any{{1, "test"}},
				},
			},
			expected: true,
		},
		{
			name: "query result with columns only",
			result: unifiedResult{
				TableData: TableData{
					Columns: []string{"id", "name"},
				},
			},
			expected: true,
		},
		{
			name: "query result with types only",
			result: unifiedResult{
				TableData: TableData{
					Types: []string{"integer", "text"},
				},
			},
			expected: true,
		},
		{
			name: "query result with values only",
			result: unifiedResult{
				TableData: TableData{
					Values: [][]any{{1, "test"}},
				},
			},
			expected: true,
		},
		{
			name: "execute result",
			result: unifiedResult{
				LastInsertID: 1,
				RowsAffected: 2,
			},
			expected: false,
		},
		{
			name:     "empty result",
			result:   unifiedResult{},
			expected: false,
		},
		{
			name: "error result",
			result: unifiedResult{
				Error: "some error",
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.result.isQueryResult()
			if got != tt.expected {
				t.Errorf("isQueryResult() = %v, want %v", got, tt.expected)
			}
		})
	}
}

func TestUnifiedResult_toRows(t *testing.T) {
	result := unifiedResult{
		TableData: TableData{
			Columns: []string{"id", "name"},
			Types:   []string{"integer", "text"},
			Values:  [][]any{{1, "test"}},
		},
		Time:  0.001,
		Error: "",
	}

	rows := result.toRows()

	if len(rows.Columns) != 2 || rows.Columns[0] != "id" || rows.Columns[1] != "name" {
		t.Errorf("toRows() columns = %v, want [id name]", rows.Columns)
	}
	if len(rows.Types) != 2 || rows.Types[0] != "integer" || rows.Types[1] != "text" {
		t.Errorf("toRows() types = %v, want [integer text]", rows.Types)
	}
	if len(rows.Values) != 1 || len(rows.Values[0]) != 2 {
		t.Errorf("toRows() values = %v, want [[1 test]]", rows.Values)
	}
	if rows.Time != 0.001 {
		t.Errorf("toRows() time = %v, want 0.001", rows.Time)
	}
}

func TestUnifiedResult_toResult(t *testing.T) {
	result := unifiedResult{
		LastInsertID: 1,
		RowsAffected: 2,
		Time:         0.002,
		Error:        "",
	}

	executeResult := result.toResult()

	if executeResult.LastInsertID != 1 {
		t.Errorf("toResult() LastInsertID = %v, want 1", executeResult.LastInsertID)
	}
	if executeResult.RowsAffected != 2 {
		t.Errorf("toResult() RowsAffected = %v, want 2", executeResult.RowsAffected)
	}
	if executeResult.Time != 0.002 {
		t.Errorf("toResult() time = %v, want 0.002", executeResult.Time)
	}
}

// Test the CTE case mentioned in the issue
func TestComplexQueryDetection(t *testing.T) {
	// Simulate response for CTE query
	cteResult := unifiedResult{
		TableData: TableData{
			Columns: []string{"x"},
			Types:   []string{"integer"},
			Values:  [][]any{{1}},
		},
		Time: 0.001,
	}

	if !cteResult.isQueryResult() {
		t.Error("CTE query should be detected as query result, not execute result")
	}
}
