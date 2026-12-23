package shard

import (
	"fmt"
	"testing"
)

// TestOfNeverChanges pins the shard of a few keys. If this test fails, the
// change you made sends keys to other shards than the ones they are stored
// in. Undo it; do not update the numbers.
func TestOfNeverChanges(t *testing.T) {
	for key, want := range map[string]int{
		"123456789": 0xCBF43926 % 64, // the published check value of CRC-32
		"":          0,
		"color":     41,
		"user:1":    2,
		"user:2":    56,
		"Hyderabad": 53,
		"\x00\xff":  50,
	} {
		if got := Of(key); got != want {
			t.Errorf("Of(%q) = %d, want %d", key, got, want)
		}
	}
}

// TestOfSpreadsKeys checks that everyday key patterns fill every shard
// about equally: 1,000 keys per shard on average, never under 850 or over
// 1,150.
func TestOfSpreadsKeys(t *testing.T) {
	for _, pattern := range []string{"%d", "k%d", "user:%d", "%08d", "%x", "orders/%d/items", "%d0000"} {
		var keys [Count]int
		for i := range Count * 1000 {
			keys[Of(fmt.Sprintf(pattern, i))]++
		}
		for s, n := range keys {
			if n < 850 || n > 1150 {
				t.Errorf("keys like %q: shard %d has %d of them, want about 1000", fmt.Sprintf(pattern, 7), s, n)
			}
		}
	}
}
