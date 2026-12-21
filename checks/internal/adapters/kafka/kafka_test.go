package kafka

import (
	"strconv"
	"testing"
)

// Партиция зависит только от ключа и лежит в пределах топика.
func TestPartitionOf(t *testing.T) {
	seen := map[int]bool{}
	for a := 30000301; a < 30000400; a++ {
		k := strconv.Itoa(a)
		p := PartitionOf(k)
		if p < 0 || p >= 3 || p != PartitionOf(k) {
			t.Fatalf("%s: %d", k, p)
		}
		seen[p] = true
	}
	if len(seen) != 3 {
		t.Fatalf("артикулы попали в %d партиций из 3", len(seen))
	}
}
