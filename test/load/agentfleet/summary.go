package agentfleet

import (
	"fmt"
	"math"
	"sort"
)

// Percentile uses nearest-rank selection so a required tail gate is never
// improved by interpolation. The input is not mutated.
func Percentile(values []float64, quantile float64) (float64, error) {
	if len(values) == 0 {
		return 0, fmt.Errorf("agentfleet: percentile of empty sample")
	}
	if quantile <= 0 || quantile > 1 {
		return 0, fmt.Errorf("agentfleet: invalid quantile %v", quantile)
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	rank := int(math.Ceil(quantile * float64(len(ordered))))
	if rank < 1 {
		rank = 1
	}
	return ordered[rank-1], nil
}
