package http

import (
	"net/http"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/command/encoding"
	"github.com/rqlite/rqlite/v10/command/proto"
)

// Test_NewQueryParams tests the NewQueryParams function for various scenarios.
func Test_NewQueryParams(t *testing.T) {
	testCases := []struct {
		name        string
		rawQuery    string
		expected    QueryParams
		expectError bool
	}{
		{"Empty Query", "", QueryParams{}, false},
		{"Valid Query", "timeout=10s&q=test", QueryParams{"timeout": "10s", "q": "test"}, false},
		{"Invalid Timeout", "timeout=invalid", nil, true},
		{"Invalid Retry", "retries=invalid", nil, true},
		{"Valid Retry", "retries=4", QueryParams{"retries": "4"}, false},
		{"Empty Limit", "limit=", nil, true},
		{"Invalid Limit", "limit=abc", nil, true},
		{"Overflowing Limit", "limit=9223372036854775808", nil, true},
		{"Empty Q", "q=", nil, true},
		{"Invalid Q", "q", nil, true},
		{"Valid Q, no case changes", "q=SELeCT", QueryParams{"q": "SELeCT"}, false},
		{"Multiple Values", "key1=value1&key2=value2", QueryParams{"key1": "value1", "key2": "value2"}, false},
		{"Mixed Case Keys", "KeyOne=value1&keyTwo=value2", QueryParams{"KeyOne": "value1", "keyTwo": "value2"}, false},
		{"Numeric Values", "num=1234", QueryParams{"num": "1234"}, false},
		{"Special Characters", "special=%40%23%24", QueryParams{"special": "@#$"}, false},
		{"Multiple Same Keys", "key=same&key=different", QueryParams{"key": "same"}, false},
		{"No Value", "key=", QueryParams{"key": ""}, false},
		{"Complex Query", "a=1&b=two&c=&d=true&e=123.456", QueryParams{"a": "1", "b": "two", "c": "", "d": "true", "e": "123.456"}, false},
		{"Invalid URL Encoding", "invalid=%ZZ", nil, true},
		{"auto", "&level=auto&freshness=1s", QueryParams{"level": "auto", "freshness": "1s"}, false},
		{"freshness_strict", "&freshness=5s&freshness_strict", QueryParams{"freshness_strict": "", "freshness": "5s"}, false},
		{"freshness_strict requires freshness", "freshness_strict", nil, true},
		{"Disable SQL parsing", "noparse", QueryParams{"noparse": ""}, false},
		{"Sync with timeout", "sync&timeout=2s", QueryParams{"sync": "", "timeout": "2s"}, false},
		{"Byte array with associative", "byte_array&associative", QueryParams{"byte_array": "", "associative": ""}, false},
		{"Requesting Raft Index", "raft_index", QueryParams{"raft_index": ""}, false},
		{"Qualify columns", "qualify_columns", QueryParams{"qualify_columns": ""}, false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req := &http.Request{
				URL: &url.URL{RawQuery: tc.rawQuery},
			}

			qp, err := NewQueryParams(req)
			if (err != nil) != tc.expectError {
				t.Errorf("Test '%s' failed: expected error: %v, got: %v", tc.name, tc.expectError, err)
			}
			if err == nil && !reflect.DeepEqual(qp, tc.expected) {
				t.Errorf("Test '%s' failed: expected: %#v, got: %#v", tc.name, tc.expected, qp)
			}
		})
	}
}

// Test_NewQueryParamsTimes tests that looking up unset timings values does
// not result in a panic, and that zero values are returned.
func Test_NewQueryParamsTimes(t *testing.T) {
	qp := QueryParams{}
	if qp.Freshness() != 0 {
		t.Errorf("Expected 0, got %v", qp.Freshness())
	}
}

// Test_QueryParams_MetricsTimes checks that timestamp presence is independent
// of whether the supplied value is valid.
func Test_QueryParams_MetricsTimes(t *testing.T) {
	// Both filters must distinguish an omitted key from an empty or invalid value.
	for key, parse := range map[string]func(QueryParams) (time.Time, bool, error){
		"at":    QueryParams.AtTime,
		"since": QueryParams.SinceTime,
	} {
		t.Run(key, func(t *testing.T) {
			// Even a valid zero timestamp is present. Preserve fractional seconds and offsets.
			for _, tc := range []struct {
				query   string
				want    time.Time
				present bool
				errExp  bool
			}{
				{"", time.Time{}, false, false},
				{key, time.Time{}, true, true},
				{key + "=", time.Time{}, true, true},
				{key + "=bad", time.Time{}, true, true},
				{key + "=0001-01-01T00:00:00Z", time.Time{}, true, false},
				{key + "=2026-01-01T01:00:00.123456789%2B01:00", time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC), true, false},
			} {
				qp, err := NewQueryParams(&http.Request{URL: &url.URL{RawQuery: tc.query}})
				if err != nil {
					t.Fatal(err)
				}
				got, present, err := parse(qp)
				if present != tc.present || (err != nil) != tc.errExp || !got.Equal(tc.want) {
					t.Errorf("query %q: got (%v, %t, %v), want (%v, %t, error=%t)", tc.query, got, present, err, tc.want, tc.present, tc.errExp)
				}
			}
		})
	}
}

// Test_QueryParams_Tables tests the Tables method for various scenarios.
func Test_QueryParams_Tables(t *testing.T) {
	testCases := []struct {
		name     string
		rawQuery string
		expected []string
	}{
		{"No tables parameter", "", nil},
		{"Empty tables parameter", "tables=", nil},
		{"Single table", "tables=users", []string{"users"}},
		{"Multiple tables", "tables=users,products,orders", []string{"users", "products", "orders"}},
		{"Tables with spaces", "tables=users, products , orders", []string{"users", "products", "orders"}},
		{"Tables with empty values", "tables=users,,products", []string{"users", "products"}},
		{"Only commas", "tables=,,,", nil},
		{"Mixed empty and valid", "tables= ,users, , products, ", []string{"users", "products"}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req := &http.Request{
				URL: &url.URL{
					RawQuery: tc.rawQuery,
				},
			}
			qp, err := NewQueryParams(req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			result := qp.Tables()
			if !reflect.DeepEqual(result, tc.expected) {
				t.Errorf("expected %v, got %v", tc.expected, result)
			}
		})
	}
}

func Test_QueryParams_Level(t *testing.T) {
	testCases := []struct {
		name     string
		rawQuery string
		expected proto.ConsistencyLevel
	}{
		{"No level parameter", "", proto.ConsistencyLevel_WEAK},
		{"Valid level parameter - none", "level=none", proto.ConsistencyLevel_NONE},
		{"Valid level parameter - nOne", "level=nOne", proto.ConsistencyLevel_NONE},
		{"Valid level parameter - weak", "level=weak", proto.ConsistencyLevel_WEAK},
		{"Valid level parameter - WEAK", "level=WEAK", proto.ConsistencyLevel_WEAK},
		{"Valid level parameter - strong", "level=strong", proto.ConsistencyLevel_STRONG},
		{"Valid level parameter - auto", "level=auto", proto.ConsistencyLevel_AUTO},
		{"Valid level parameter - linearizable", "level=linearizable", proto.ConsistencyLevel_LINEARIZABLE},
		{"Invalid level parameter", "level=invalid", proto.ConsistencyLevel_WEAK},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req := &http.Request{
				URL: &url.URL{
					RawQuery: tc.rawQuery,
				},
			}
			qp, err := NewQueryParams(req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			result := qp.Level()
			if result != tc.expected {
				t.Errorf("expected %v, got %v", tc.expected, result)
			}
		})
	}
}

func Test_QueryParams_BackupFormat(t *testing.T) {
	testCases := []struct {
		name     string
		rawQuery string
		expected proto.BackupRequest_Format
	}{
		{"No format parameter", "", proto.BackupRequest_BACKUP_REQUEST_FORMAT_BINARY},
		{"Valid format parameter - binary", "fmt=binary", proto.BackupRequest_BACKUP_REQUEST_FORMAT_BINARY},
		{"Valid format parameter - sql", "fmt=sql", proto.BackupRequest_BACKUP_REQUEST_FORMAT_SQL},
		{"Valid format parameter - SQL", "fmt=SQL", proto.BackupRequest_BACKUP_REQUEST_FORMAT_SQL},
		{"Valid format parameter - SqL", "fmt=SqL", proto.BackupRequest_BACKUP_REQUEST_FORMAT_SQL},
		{"Valid format parameter - delete", "fmt=delete", proto.BackupRequest_BACKUP_REQUEST_FORMAT_DELETE},
		{"Invalid format parameter", "fmt=invalid", proto.BackupRequest_BACKUP_REQUEST_FORMAT_BINARY},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req := &http.Request{
				URL: &url.URL{
					RawQuery: tc.rawQuery,
				},
			}
			qp, err := NewQueryParams(req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			result := qp.BackupFormat()
			if result != tc.expected {
				t.Errorf("expected %v, got %v", tc.expected, result)
			}
		})
	}
}

func Test_QueryParams_Limit(t *testing.T) {
	for _, tc := range []struct {
		rawQuery string
		want     int64
	}{
		{"", 42},
		{"limit=0", 0},
		{"limit=17", 17},
		{"limit=-1", -1},
		{"limit=4294967296", 4294967296},
	} {
		qp, err := NewQueryParams(&http.Request{URL: &url.URL{RawQuery: tc.rawQuery}})
		if err != nil {
			t.Fatal(err)
		}
		if got := qp.Limit(42); got != tc.want {
			t.Errorf("query %q: got %d, want %d", tc.rawQuery, got, tc.want)
		}
	}
}

func Test_QueryParams_TrailingLogs(t *testing.T) {
	def := 100

	testCases := []struct {
		name     string
		rawQuery string
		expected int
	}{
		{"valid value", "trailing_logs=10", 10},
		{"zero value", "trailing_logs=0", 0},
		{"negative", "trailing_logs=-1", def},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req := &http.Request{
				URL: &url.URL{
					RawQuery: tc.rawQuery,
				},
			}
			qp, err := NewQueryParams(req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			n := qp.TrailingLogs(def)
			if n != tc.expected {
				t.Errorf("expected %v, got %v", tc.expected, n)
			}
		})
	}
}

func Test_QueryParams_Errors(t *testing.T) {
	testCases := []struct {
		name     string
		rawQuery string
		expected encoding.ErrorFormat
	}{
		{"No errors parameter", "", encoding.ErrorFormatBoth},
		{"errors=v1", "errors=v1", encoding.ErrorFormatV1},
		{"errors=V1", "errors=V1", encoding.ErrorFormatV1},
		{"errors=v2", "errors=v2", encoding.ErrorFormatV2},
		{"errors=V2", "errors=V2", encoding.ErrorFormatV2},
		{"errors with empty value", "errors=", encoding.ErrorFormatBoth},
		{"errors with no value", "errors", encoding.ErrorFormatBoth},
		{"errors=both", "errors=both", encoding.ErrorFormatBoth},
		{"Invalid errors parameter", "errors=v3", encoding.ErrorFormatBoth},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req := &http.Request{
				URL: &url.URL{
					RawQuery: tc.rawQuery,
				},
			}
			qp, err := NewQueryParams(req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := qp.Errors(); got != tc.expected {
				t.Errorf("expected %v, got %v", tc.expected, got)
			}
		})
	}
}
