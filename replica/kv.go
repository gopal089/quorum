package replica

import "github.com/gopal089/quorum/kv"

// Replica is one node's copy of the key-value store, kept in step with the
// others through Raft: a Machine that replicates a kv.Store. It is not safe
// for concurrent use.
type Replica struct {
	*Machine[kv.Command, kv.Result]
	store *kv.Store
}

// Response and Output are what a Replica answers and produces.
type (
	Response = ResponseOf[kv.Result]
	Output   = OutputOf[kv.Result]
)

// New creates a replica of the key-value store; see NewMachine.
func New(cfg Config) (*Replica, error) {
	store := kv.NewStore()
	m, err := NewMachine(cfg, kvState{store})
	if err != nil {
		return nil, err
	}
	return &Replica{Machine: m, store: store}, nil
}

// Store returns the key-value store. Read it only from the goroutine that
// drives the replica, or through its own locking (kv.Store is safe for
// concurrent use).
func (r *Replica) Store() *kv.Store { return r.store }

// kvState makes a kv.Store a StateMachine.
type kvState struct{ *kv.Store }

func (kvState) Encode(cmd kv.Command) ([]byte, error) { return cmd.MarshalBinary() }

func (kvState) Decode(data []byte) (kv.Command, error) {
	var cmd kv.Command
	err := cmd.UnmarshalBinary(data)
	return cmd, err
}

func (kvState) ReadOnly(cmd kv.Command) bool { return cmd.Op == kv.OpGet }

// Read runs a GET without its client ID, so that it leaves no trace in the
// client's session. (Reads change nothing, so a retried GET can simply run
// again.)
func (s kvState) Read(cmd kv.Command) (kv.Result, error) {
	return s.Apply(kv.Command{Op: kv.OpGet, Key: cmd.Key})
}
