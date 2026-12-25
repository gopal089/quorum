package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
)

// HTTP headers of the client API.
const (
	// HeaderClientID and HeaderSeq carry a request's client ID and sequence
	// number (decimal). Send both or neither; with them, a retried request
	// is applied at most once.
	HeaderClientID = "Quorum-Client-Id"
	HeaderSeq      = "Quorum-Seq"
	// HeaderLeader names the leader's ID on a redirect from a follower.
	HeaderLeader = "Quorum-Leader"
	// HeaderDuplicate is "true" when the request had already been applied
	// and the saved result was returned.
	HeaderDuplicate = "Quorum-Duplicate"
	// HeaderWrongGroup is on the answer of a data group that does not serve
	// the key's shard. Its value is the number of the configuration to go by
	// for this shard, as far as the group knows, or 0 if it knows none. See
	// group.WrongGroupError and shard.Finder.
	HeaderWrongGroup = "Quorum-Wrong-Group"
)

// Handler returns the client API:
//
//	PUT    /kv/{key}   set the value (request body)            -> 204
//	POST   /kv/{key}   append the body to the value            -> 204
//	DELETE /kv/{key}   remove the key                          -> 204
//	GET    /kv/{key}   read the value                          -> 200 or 404
//	GET    /status     this node's Raft status, as JSON        -> 200
//	GET    /metrics    metrics in the Prometheus text format   -> 200
//	GET    /healthz    liveness check                          -> 200
//
// Every write goes through the Raft log and is answered once its entry is
// committed and applied; reads are answered with ReadIndex (or through the
// log, with Config.LogReads). Either way answers are linearizable. A
// follower answers 307 with a Location on the leader (and the leader's ID
// in Quorum-Leader); with no leader known it answers 503.
// 503 also means "retry": the request timed out or leadership changed
// before it committed, so it may or may not have been applied, and
// retrying with the same Quorum-Client-Id and Quorum-Seq is safe.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	keyAPI{do: s.Do, timeout: s.cfg.RequestTimeout, fail: func(w http.ResponseWriter, r *http.Request, err error) {
		s.writeError(w, r, err, keyErrorStatus(err))
	}}.register(mux)
	s.registerNodeAPI(mux, s.Status)
	return mux
}

// registerNodeAPI adds the pages that every kind of server has.
func (n *node[C, R]) registerNodeAPI(mux *http.ServeMux, status func() NodeStatus) {
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, status()) })
	mux.HandleFunc("GET /metrics", n.handleMetrics)
	mux.HandleFunc("GET /healthz", handleHealth)
}

// keyAPI is the part of the client API that reads and writes keys.
type keyAPI struct {
	do      func(context.Context, kv.Command) (kv.Result, error)
	timeout time.Duration // how long do may take
	fail    func(w http.ResponseWriter, r *http.Request, err error)
}

func (a keyAPI) register(mux *http.ServeMux) {
	mux.HandleFunc("PUT /kv/{key...}", a.handleWrite(kv.OpPut))
	mux.HandleFunc("POST /kv/{key...}", a.handleWrite(kv.OpAppend))
	mux.HandleFunc("DELETE /kv/{key...}", a.handleWrite(kv.OpDelete))
	mux.HandleFunc("GET /kv/{key...}", a.handleGet)
}

func (a keyAPI) handleWrite(op kv.Op) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cmd := kv.Command{Op: op, Key: r.PathValue("key")}
		var err error
		if cmd.ClientID, cmd.Seq, err = clientHeaders(r); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if op != kv.OpDelete {
			value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, kv.MaxValueSize))
			if err != nil {
				if tooBig := (*http.MaxBytesError)(nil); errors.As(err, &tooBig) {
					http.Error(w, fmt.Sprintf("value is larger than %d bytes", kv.MaxValueSize),
						http.StatusRequestEntityTooLarge)
					return
				}
				http.Error(w, "reading request body: "+err.Error(), http.StatusBadRequest)
				return
			}
			cmd.Value = value
		}
		res, err := a.run(r, cmd)
		if err != nil {
			a.fail(w, r, err)
			return
		}
		if res.Duplicate {
			w.Header().Set(HeaderDuplicate, "true")
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (a keyAPI) handleGet(w http.ResponseWriter, r *http.Request) {
	cmd := kv.Command{Op: kv.OpGet, Key: r.PathValue("key")}
	var err error
	if cmd.ClientID, cmd.Seq, err = clientHeaders(r); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	res, err := a.run(r, cmd)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if res.Duplicate {
		w.Header().Set(HeaderDuplicate, "true")
	}
	if !res.Found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	h := w.Header()
	// Values are arbitrary bytes. Never let a browser guess they are HTML.
	h.Set("Content-Type", "application/octet-stream")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Length", strconv.Itoa(len(res.Value)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(res.Value) // a failed write means the client went away
}

// run runs cmd with the request timeout.
func (a keyAPI) run(r *http.Request, cmd kv.Command) (kv.Result, error) {
	ctx, cancel := context.WithTimeout(r.Context(), a.timeout)
	defer cancel()
	return a.do(ctx, cmd)
}

// keyErrorStatus returns the HTTP status for an error of the key-value
// store, or 0 for any other error.
func keyErrorStatus(err error) int {
	switch {
	case errors.Is(err, kv.ErrInvalidCommand):
		return http.StatusBadRequest
	case errors.Is(err, kv.ErrStaleRequest):
		return http.StatusConflict
	default:
		return 0
	}
}

// clientHeaders returns a request's client ID and sequence number, or two
// zeros if it has neither.
func clientHeaders(r *http.Request) (clientID, seq uint64, err error) {
	id, num := r.Header.Get(HeaderClientID), r.Header.Get(HeaderSeq)
	if id == "" && num == "" {
		return 0, 0, nil
	}
	if id == "" || num == "" {
		return 0, 0, fmt.Errorf("send both %s and %s, or neither", HeaderClientID, HeaderSeq)
	}
	if clientID, err = strconv.ParseUint(id, 10, 64); err != nil || clientID == 0 {
		return 0, 0, fmt.Errorf("%s must be a non-zero decimal number", HeaderClientID)
	}
	if seq, err = strconv.ParseUint(num, 10, 64); err != nil || seq == 0 {
		return 0, 0, fmt.Errorf("%s must be a decimal number from 1 up", HeaderSeq)
	}
	return clientID, seq, nil
}

// writeError answers a request that failed with err. If err is one of the
// service's own errors, status is the HTTP status for it, otherwise 0: the
// errors that any node can have are handled here.
func (n *node[C, R]) writeError(w http.ResponseWriter, r *http.Request, err error, status int) {
	var notLeader *NotLeaderError
	switch {
	case errors.As(err, &notLeader):
		if notLeader.Leader == raft.None {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "no leader right now (an election is probably under way); retry shortly",
				http.StatusServiceUnavailable)
			return
		}
		w.Header().Set(HeaderLeader, strconv.FormatUint(notLeader.Leader, 10))
		if notLeader.LeaderURL == "" {
			http.Error(w, fmt.Sprintf("not the leader; the leader is n%d", notLeader.Leader),
				http.StatusMisdirectedRequest)
			return
		}
		w.Header().Set("Location", strings.TrimSuffix(notLeader.LeaderURL, "/")+r.URL.RequestURI())
		http.Error(w, fmt.Sprintf("not the leader; the leader is n%d at %s", notLeader.Leader, notLeader.LeaderURL),
			http.StatusTemporaryRedirect)
	case status != 0:
		http.Error(w, err.Error(), status)
	case errors.Is(err, ErrProposalDropped):
		http.Error(w, "leadership changed before the request committed; it may or may not have been applied, retry it",
			http.StatusServiceUnavailable)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		http.Error(w, "timed out waiting for the request to commit; it may or may not have been applied, retry it",
			http.StatusServiceUnavailable)
	case errors.Is(err, ErrClosed):
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
	default:
		n.log.Error("request failed", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

// NodeStatus is what GET /status returns.
type NodeStatus struct {
	ID        uint64 `json:"id"`
	Role      string `json:"role"`
	Term      uint64 `json:"term"`
	Leader    uint64 `json:"leader"`
	LeaderURL string `json:"leader_url,omitempty"`
	Commit    uint64 `json:"commit"`
	Applied   uint64 `json:"applied"`
	LastIndex uint64 `json:"last_index"`
	// SnapshotIndex is the last entry the latest snapshot covers, and
	// LogEntries how many entries the in-memory log still holds.
	SnapshotIndex uint64                `json:"snapshot_index"`
	LogEntries    uint64                `json:"log_entries"`
	Keys          int                   `json:"keys"`
	Sessions      int                   `json:"sessions"`
	StateHash     string                `json:"state_hash"`
	Peers         map[string]PeerStatus `json:"peers,omitempty"`

	// Group is the ID of a data group's node. Shards is how many shards the
	// group serves, Arriving how many it still waits for, and Leaving how
	// many it still has to hand over; it goes on serving some of the last
	// ones until their new owner is ready. ArrivedBytes is how much of the
	// arriving shards is there already. Config is the number of the
	// configuration that the group is at or, for a node of the shard
	// controller, of the newest one it has made. An unsharded node has none
	// of these.
	Group        uint64 `json:"group,omitempty"`
	Shards       int    `json:"shards,omitempty"`
	Arriving     int    `json:"arriving,omitempty"`
	ArrivedBytes uint64 `json:"arrived_bytes,omitempty"`
	Leaving      int    `json:"leaving,omitempty"`
	Config       uint64 `json:"config,omitempty"`
}

// PeerStatus is this node's view of one other node.
type PeerStatus struct {
	Addr      string `json:"addr"`
	Reachable bool   `json:"reachable"`
	Sent      uint64 `json:"sent"`
	Failed    uint64 `json:"failed"`
	Dropped   uint64 `json:"dropped"`
}

// Status returns this node's current status.
func (s *Server) Status() NodeStatus {
	ns := s.nodeStatus()
	ns.Keys, ns.Sessions = s.kv.Len(), s.kv.Sessions()
	ns.StateHash = fmt.Sprintf("%016x", s.kv.Hash())
	return ns
}

// nodeStatus returns the part of a node's status that does not depend on
// what it replicates.
func (n *node[C, R]) nodeStatus() NodeStatus {
	st := *n.status.Load()
	ns := NodeStatus{
		ID: n.cfg.ID, Role: st.Role.String(), Term: st.Term, Leader: st.Lead,
		LeaderURL: n.cfg.ClientURLs[st.Lead], Commit: st.Commit, Applied: st.Applied,
		LastIndex: st.LastIndex, SnapshotIndex: st.SnapshotIndex, LogEntries: st.LastIndex + 1 - st.FirstIndex,
	}
	if n.transport != nil {
		stats := n.transport.Stats()
		ns.Peers = make(map[string]PeerStatus, len(stats))
		for _, id := range slices.Sorted(maps.Keys(stats)) {
			p := stats[id]
			ns.Peers[fmt.Sprintf("n%d", id)] = PeerStatus{Addr: p.Addr, Reachable: p.Reachable,
				Sent: p.Sent, Failed: p.Failed, Dropped: p.Dropped}
		}
	}
	return ns
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v) // a failed write means the client went away
}

func handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, "ok\n")
}
