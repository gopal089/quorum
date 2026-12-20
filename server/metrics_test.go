package server

import (
	"bufio"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// scrape fetches /metrics and returns each sample's value by its name
// (with labels), checking the text format on the way: every sample belongs
// to a metric declared with HELP and TYPE.
func scrape(t *testing.T, s *Server) map[string]float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Fatalf("GET /metrics: %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	samples := make(map[string]float64)
	declared := make(map[string]string) // name -> type
	sc := bufio.NewScanner(rec.Body)
	for sc.Scan() {
		line := sc.Text()
		if f := strings.Fields(line); len(f) >= 4 && f[0] == "#" && f[1] == "TYPE" {
			declared[f[2]] = f[3]
			continue
		}
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, " ")
		if !ok {
			t.Fatalf("bad sample line %q", line)
		}
		base, _, _ := strings.Cut(name, "{")
		for _, suffix := range []string{"_bucket", "_sum", "_count"} {
			if trimmed := strings.TrimSuffix(base, suffix); declared[trimmed] == "histogram" {
				base = trimmed
			}
		}
		if declared[base] == "" {
			t.Fatalf("sample %q has no TYPE line", name)
		}
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Fatalf("sample %q: %v", line, err)
		}
		samples[name] = v
	}
	return samples
}

func TestMetrics(t *testing.T) {
	c := newCluster(t, 1, func(cfg *Config) { cfg.SnapshotEvery = 5 })
	for i := range 12 {
		c.do(put(fmt.Sprintf("k%d", i%3), "v"))
	}
	for range 3 {
		c.do(get("k1"))
	}
	srv := c.nodes[1].srv
	waitFor(t, 5*time.Second, "the counters to settle", func() bool {
		m := scrape(t, srv)
		return m["quorum_proposal_latency_seconds_count"] == 12 && m["quorum_read_latency_seconds_count"] == 3
	})
	m := scrape(t, srv)
	for name, want := range map[string]float64{
		"quorum_is_leader":                                  1,
		"quorum_term":                                       1,
		"quorum_commit_index":                               13, // the no-op and 12 writes; reads add nothing
		"quorum_applied_index":                              13,
		"quorum_apply_lag":                                  0,
		"quorum_snapshot_index":                             10,
		"quorum_log_entries":                                8, // 6-13: the 5 kept before the snapshot, and 11-13
		`quorum_snapshots_total{source="taken"}`:            2,
		"quorum_elections_total":                            1,
		`quorum_snapshots_total{source="installed"}`:        0,
		`quorum_proposal_latency_seconds_bucket{le="+Inf"}`: 12,
	} {
		if got, ok := m[name]; !ok || got != want {
			t.Errorf("%s = %v (present: %v), want %v", name, got, ok, want)
		}
	}
	if m["quorum_log_bytes"] <= 0 || m["quorum_proposal_latency_seconds_sum"] <= 0 {
		t.Errorf("log bytes %v, proposal latency sum %v; want both above 0", m["quorum_log_bytes"], m["quorum_proposal_latency_seconds_sum"])
	}
	// Buckets count everything at or below their bound, so they never go down.
	prev := 0.0
	for _, b := range latencyBuckets {
		v := m[fmt.Sprintf("quorum_read_latency_seconds_bucket{le=%q}", formatFloat(b))]
		if v < prev {
			t.Fatalf("read latency bucket %v = %v, below the previous bucket's %v", b, v, prev)
		}
		prev = v
	}
}

func TestHistogramBuckets(t *testing.T) {
	var h histogram
	for _, d := range []time.Duration{100 * time.Microsecond, 2 * time.Millisecond, 2 * time.Millisecond, 10 * time.Second} {
		h.observe(d)
	}
	var b strings.Builder
	writeHistogram(&b, "x", "test", &h)
	for _, want := range []string{`x_bucket{le="0.0005"} 1`, `x_bucket{le="0.0025"} 3`, `x_bucket{le="2.5"} 3`,
		`x_bucket{le="+Inf"} 4`, "x_count 4", "x_sum 10.0041"} {
		if !strings.Contains(b.String(), want+"\n") {
			t.Errorf("histogram output has no %q:\n%s", want, b.String())
		}
	}
}
