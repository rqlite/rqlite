package http

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/rqlite/rqlite/v10/auth"
	"github.com/rqlite/rqlite/v10/monitor"
)

// HistoryReader provides read access to a node's retained samples.
type HistoryReader interface {
	// All returns samples oldest first, or an empty slice when history is empty.
	All() []monitor.Sample
	AtOrBefore(time.Time) (monitor.Sample, bool)
}

// handleHistory serves the local history or the sample at or before a given time.
func (s *Service) handleHistory(w http.ResponseWriter, r *http.Request, qp QueryParams) {
	if !s.CheckRequestPerm(r, auth.PermStatus) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if s.History == nil {
		http.Error(w, "monitor history unavailable", http.StatusServiceUnavailable)
		return
	}

	var data any
	if at, ok := qp["at"]; ok {
		t, err := time.Parse(time.RFC3339Nano, at)
		if err != nil {
			http.Error(w, "at must be an RFC3339 timestamp", http.StatusBadRequest)
			return
		}
		sample, found := s.History.AtOrBefore(t)
		if !found {
			http.Error(w, "no retained sample at or before the requested time", http.StatusNotFound)
			return
		}
		data = sample
	} else {
		data = s.History.All()
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	if qp.Pretty() {
		enc.SetIndent("", "    ")
	}
	if err := enc.Encode(data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
