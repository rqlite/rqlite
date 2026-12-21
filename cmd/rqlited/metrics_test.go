package main

import (
	"encoding/json"
	"expvar"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	httpd "github.com/rqlite/rqlite/v10/http"
	"github.com/rqlite/rqlite/v10/internal/metrics"
)

// TestExpvarCompatibility protects the /debug/vars fields published before
// the metrics refactor. New fields and namespaces are allowed.
func TestExpvarCompatibility(t *testing.T) {
	data, err := os.ReadFile("testdata/expvar.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]map[string]string
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}

	s := httpd.New("", nil, nil, nil, nil)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /debug/vars returned %d", w.Code)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}

	registered := make(map[expvar.Var]metrics.Definition)
	metrics.Do(func(d metrics.Definition, v expvar.Var) {
		registered[v] = d
	})
	for ns, fields := range schema {
		m, ok := expvar.Get(ns).(*expvar.Map)
		if !ok {
			t.Errorf("missing expvar map %q", ns)
			continue
		}
		var values map[string]any
		if err := json.Unmarshal(body[ns], &values); err != nil {
			t.Errorf("invalid /debug/vars map %q: %v", ns, err)
			continue
		}
		for name, kind := range fields {
			if _, ok := values[name].(float64); !ok {
				t.Errorf("missing or non-numeric /debug/vars field %s.%s", ns, name)
			}
			v := m.Get(name)
			_, isInt := v.(*expvar.Int)
			_, isFloat := v.(*expvar.Float)
			if !(kind == "int" && isInt || kind == "float" && isFloat) {
				t.Errorf("%s.%s has type %T, want %s", ns, name, v, kind)
			}
			d, ok := registered[v]
			if !ok || d.Namespace != ns || d.Name != name || d.Description == "" {
				t.Errorf("invalid definition for %s.%s: %+v", ns, name, d)
			}
		}
	}
}
