package server

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gopal089/quorum/raft"
)

// metrics are the counters a node keeps for GET /metrics. The loop
// goroutine updates the Raft ones; request handlers record latencies.
type metrics struct {
	elections          atomic.Uint64 // elections this node started
	snapshotsTaken     atomic.Uint64
	snapshotsInstalled atomic.Uint64
	walBytes           atomic.Int64
	proposals          histogram // writes: from Do until committed and applied
	reads              histogram // GETs: from Do until answered
}

// latencyBuckets are the histogram bucket bounds, in seconds.
var latencyBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5}

// histogram counts durations into latencyBuckets, Prometheus-style: each
// bucket counts the observations at or below its bound.
type histogram struct {
	counts [13]atomic.Uint64 // one per bucket, plus +Inf
	sumNs  atomic.Uint64
}

func (h *histogram) observe(d time.Duration) {
	s := d.Seconds()
	i := len(latencyBuckets)
	for j, b := range latencyBuckets {
		if s <= b {
			i = j
			break
		}
	}
	h.counts[i].Add(1)
	h.sumNs.Add(uint64(max(d, 0)))
}

// handleMetrics serves the node's metrics in the Prometheus text format,
// version 0.0.4.
func (n *node[C, R]) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	n.writeMetrics(w)
}

func writeGauge(w io.Writer, name, help string, v float64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %s\n", name, help, name, name, formatFloat(v))
}

func writeCounter(w io.Writer, name, help string, v uint64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
}

func (n *node[C, R]) writeMetrics(w io.Writer) {
	st := *n.status.Load()
	m := &n.metrics
	isLeader := 0.0
	if st.Role == raft.Leader {
		isLeader = 1
	}
	writeGauge(w, "quorum_term", "Current Raft term.", float64(st.Term))
	writeGauge(w, "quorum_is_leader", "1 if this node is the leader, else 0.", isLeader)
	writeGauge(w, "quorum_commit_index", "Highest log index known to be committed.", float64(st.Commit))
	writeGauge(w, "quorum_applied_index", "Highest log index applied to the "+n.replicates+".", float64(st.Applied))
	writeGauge(w, "quorum_apply_lag", "Committed entries not yet applied (commit index minus applied index).",
		float64(st.Commit-min(st.Applied, st.Commit)))
	writeGauge(w, "quorum_log_entries", "Entries in the in-memory Raft log (some may also be in the snapshot).", float64(st.LastIndex+1-st.FirstIndex))
	writeGauge(w, "quorum_log_bytes", "Size of the write-ahead log file in bytes.", float64(m.walBytes.Load()))
	writeGauge(w, "quorum_snapshot_index", "Last log index covered by the latest snapshot.", float64(st.SnapshotIndex))
	fmt.Fprintf(w, "# HELP quorum_snapshots_total Snapshots this node took of its own state, or installed from the leader.\n")
	fmt.Fprintf(w, "# TYPE quorum_snapshots_total counter\n")
	fmt.Fprintf(w, "quorum_snapshots_total{source=\"taken\"} %d\n", m.snapshotsTaken.Load())
	fmt.Fprintf(w, "quorum_snapshots_total{source=\"installed\"} %d\n", m.snapshotsInstalled.Load())
	writeCounter(w, "quorum_elections_total", "Elections this node started (times it became a candidate).", m.elections.Load())
	writeHistogram(w, "quorum_proposal_latency_seconds", "Time for a write to be committed and applied.", &m.proposals)
	writeHistogram(w, "quorum_read_latency_seconds", "Time to answer a read.", &m.reads)
	if n.ownMetrics != nil {
		n.ownMetrics(w)
	}
}

func writeHistogram(w io.Writer, name, help string, h *histogram) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)
	var cum uint64
	for i, b := range latencyBuckets {
		cum += h.counts[i].Load()
		fmt.Fprintf(w, "%s_bucket{le=%q} %d\n", name, formatFloat(b), cum)
	}
	cum += h.counts[len(latencyBuckets)].Load()
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", name, cum)
	fmt.Fprintf(w, "%s_sum %s\n", name, formatFloat(float64(h.sumNs.Load())/1e9))
	fmt.Fprintf(w, "%s_count %d\n", name, cum) // equal to the +Inf bucket, as Prometheus expects
}

func formatFloat(v float64) string {
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}
