package expvarutil

import (
	"expvar"
	"maps"
	"math"
	"testing"
)

func TestNumbers(t *testing.T) {
	m := new(expvar.Map).Init()
	const count int64 = 1<<53 + 1
	m.Add("count", count)
	m.AddFloat("ratio", 0.75)
	m.AddFloat("nan", math.NaN())
	m.AddFloat("inf", math.Inf(1))
	m.AddFloat("neg_inf", math.Inf(-1))
	m.Set("label", new(expvar.String))
	nested := new(expvar.Map).Init()
	nested.Add("other", 1)
	m.Set("nested", nested)

	got := Numbers(m)
	m.Add("count", 1)
	m.AddFloat("ratio", 0.25)
	want := map[string]any{"count": count, "ratio": 0.75}
	if !maps.Equal(got, want) {
		t.Fatalf("Numbers returned %v, want %v", got, want)
	}
}
