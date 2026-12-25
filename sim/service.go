package sim

import (
	"math/rand/v2"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/replica"
)

// service is what a simulated cluster replicates and what its clients ask
// for. Everything else is the same for every service: Raft, the network,
// the disks, the faults, and how clients retry and follow redirects.
//
// Commands and results are of type any here, because each service has its
// own; the simulator only passes them along.
type service interface {
	// boot builds a node's replica from what the node has saved.
	boot(cfg replica.Config) (anyReplica, error)
	// pick chooses at random what a client asks for in request seq.
	pick(rng *rand.Rand, client, seq uint64) any
	// stateName says what the nodes replicate, for the story.
	stateName() string
	// describe names a command, such as put(k1, "2.5;").
	describe(cmd any) string
	// describeEntry does the same for a log entry, with the client that
	// sent the command.
	describeEntry(data []byte) string
	// describeAnswer says what a client was told.
	describeAnswer(cmd, res any, err error) string
	// isAnswer reports whether err is an answer to the client, rather than
	// a sign that something is broken.
	isAnswer(err error) bool
	// sender returns the client and sequence number of a log entry's
	// command, or zeros if it has none.
	sender(data []byte) (client, seq uint64)
	// quiet reports whether a command is not worth reading about, and
	// quietEntry the same for a log entry. Their events are marked as quiet.
	quiet(cmd any) bool
	quietEntry(data []byte) bool
	// The next three are for checks that only make sense for this service.
	// applied is called after node sn has applied entries or installed a
	// snapshot, and committed once for every entry, when the first node
	// applies it. answering is called when a node sends the outcome of a
	// client's command, which is an error or not.
	applied(s *Sim, sn *simNode, installed bool)
	committed(s *Sim, sn *simNode, e raft.Entry)
	answering(s *Sim, sn *simNode, cmd any, err error)
	// check checks what the clients saw for linearizability, giving up
	// after timeout (0 means no limit).
	check(history []clientRecord, timeout time.Duration) checker.Result
}

// plainService has the parts of a service that only some services need.
type plainService struct{}

func (plainService) quiet(any) bool                       { return false }
func (plainService) quietEntry([]byte) bool               { return false }
func (plainService) applied(*Sim, *simNode, bool)         {}
func (plainService) committed(*Sim, *simNode, raft.Entry) {}
func (plainService) answering(*Sim, *simNode, any, error) {}

// clientRecord is one client operation, written down as the client saw it.
type clientRecord struct {
	client    int // from 0
	cmd       any
	res       any   // the answer, once there is one
	err       error // or the error that was the answer
	call, ret int64 // when it was sent and answered (see Sim.stamp); ret is 0 without an answer
	unknown   bool  // the client gave up: it may or may not have taken effect
	note      string
}

// anyReplica is one node's replica of any service: a replica.Machine
// without its command and result types.
type anyReplica interface {
	Tick()
	Step(m raft.Message) error
	Status() raft.Status
	Submit(t replica.Ticket, cmd any) *replica.ResponseOf[any]
	HandleReady(p replica.Persister, s replica.Sender) (replica.OutputOf[any], error)
	// Hash returns a fingerprint of the replicated state. Nodes that
	// applied the same commands have the same one.
	Hash() uint64
}

// untyped turns a Machine into an anyReplica.
type untyped[C, R any, S interface{ Hash() uint64 }] struct {
	*replica.Machine[C, R]
	state S
}

func (u untyped[C, R, S]) Hash() uint64 { return u.state.Hash() }

func (u untyped[C, R, S]) Submit(t replica.Ticket, cmd any) *replica.ResponseOf[any] {
	r := u.Machine.Submit(t, cmd.(C))
	if r == nil {
		return nil
	}
	return &replica.ResponseOf[any]{Ticket: r.Ticket, Result: r.Result, Err: r.Err}
}

func (u untyped[C, R, S]) HandleReady(p replica.Persister, s replica.Sender) (replica.OutputOf[any], error) {
	out, err := u.Machine.HandleReady(p, s)
	responses := make([]replica.ResponseOf[any], len(out.Responses))
	for i, r := range out.Responses {
		responses[i] = replica.ResponseOf[any]{Ticket: r.Ticket, Result: r.Result, Err: r.Err}
	}
	return replica.OutputOf[any]{Responses: responses, Applied: out.Applied, Installed: out.Installed, Taken: out.Taken}, err
}
