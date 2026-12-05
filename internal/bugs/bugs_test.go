package bugs

import "testing"

func TestParseAndString(t *testing.T) {
	for _, b := range All() {
		got, err := Parse(b.String())
		if err != nil || got != b {
			t.Fatalf("Parse(%q) = %v, %v; want %v", b.String(), got, err, b)
		}
		if b.Describe() == "" {
			t.Fatalf("%v has no description", b)
		}
	}
	two, err := Parse("double-vote, stale-read")
	if err != nil || !two.Has(DoubleVote) || !two.Has(StaleRead) || two.Has(CommitOldTerm) {
		t.Fatalf("Parse of two names = %v, %v", two, err)
	}
	if two.String() != "double-vote,stale-read" {
		t.Fatalf("String() = %q", two.String())
	}
	for _, empty := range []string{"", "none"} {
		if s, err := Parse(empty); err != nil || s != 0 {
			t.Fatalf("Parse(%q) = %v, %v; want the empty set", empty, s, err)
		}
	}
	if Set(0).String() != "none" || Set(0).Has(0) {
		t.Fatal("the empty set should print as none and contain nothing")
	}
	if _, err := Parse("no-such-bug"); err == nil {
		t.Fatal("Parse accepted an unknown bug")
	}
}
