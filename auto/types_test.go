package auto

import (
	"encoding/json"
	"testing"
)

// TestDurationJSONIntegerPrecision verifies that integer nanosecond values
// retain their exact precision and that invalid durations are rejected, while
// fractional, exponential and string inputs retain their existing behavior.
func TestDurationJSONIntegerPrecision(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  int64
	}{
		{"9007199254740993", 9007199254740993},
		{"9223372036854775807", 9223372036854775807},
		{"1000000000", 1000000000},
		{"1.5", 1},
		{"1e3", 1000},
		{"\"9007199254740993ns\"", 9007199254740993},
	} {
		var d Duration
		if err := json.Unmarshal([]byte(tc.input), &d); err != nil || int64(d) != tc.want {
			t.Errorf("%s: duration=%d, err=%v; want %d", tc.input, d, err, tc.want)
		}
	}
	for _, input := range []string{"0", "-1", "9223372036854775808", "1e100", "0.5"} {
		var d Duration
		if err := json.Unmarshal([]byte(input), &d); err == nil {
			t.Errorf("%s: expected error", input)
		}
	}
}
