package main

import (
	"bytes"
	"encoding/json"
	"maps"
	"testing"
)

func TestWriteJSONDuplicateColumns(t *testing.T) {
	var buf bytes.Buffer
	writeJSON(&buf, &TableData{
		Columns: []string{"id", "id", "id_2", "id"},
		Values:  [][]any{{1, 2, 3, 4}},
	})

	var rows []map[string]int
	if err := json.Unmarshal(buf.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"id": 1, "id_3": 2, "id_2": 3, "id_4": 4}
	if len(rows) != 1 || !maps.Equal(rows[0], want) {
		t.Fatalf("got %v, want one row with %v", rows, want)
	}
}
