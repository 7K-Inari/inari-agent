package agentfleet

import (
	"math"
	"testing"
)

func TestPercentileNearestRankAndEmpty(t *testing.T) {
	values := make([]float64, 100)
	for i := range values {
		values[i] = float64(100 - i)
	}
	p95, err := Percentile(values, 0.95)
	if err != nil || p95 != 95 {
		t.Fatalf("p95 = %v, err=%v, want 95", p95, err)
	}
	if values[0] != 100 {
		t.Fatal("Percentile mutated its input")
	}
	if _, err := Percentile(nil, 0.95); err == nil {
		t.Fatal("empty sample must fail a gate, not return zero")
	}
	p50, err := Percentile([]float64{1, 2, 3, 4}, 0.50)
	if err != nil || math.Abs(p50-2) > 0.001 {
		t.Fatalf("p50 = %v, err=%v, want 2", p50, err)
	}
}
