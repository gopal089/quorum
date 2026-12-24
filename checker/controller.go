package checker

import (
	"fmt"
	"hash/fnv"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/gopal089/quorum/shard"
)

// ControllerOperation is one client operation on the shard controller as
// the client saw it: what it asked, when, and what answer it got back, when.
type ControllerOperation struct {
	Client  int // client number, from 0
	Command shard.Command

	// The answer, unless Unknown: a configuration, or an error that says why
	// there is none.
	Config shard.Config
	Err    error
	// Unknown means the client gave up waiting. A JOIN or LEAVE may have
	// taken effect (at any moment after Call) or not at all.
	Unknown bool

	// Call, Return and Note are as in Operation.
	Call, Return int64
	Note         string
}

// CheckController checks a history of the shard controller for
// linearizability, giving up after timeout (0 means no limit). Every answer
// has to be the one that a single controller would have given, a JOIN or
// LEAVE carried out exactly once included.
//
// The controller is one object, not many keys that can be checked one by
// one, so this is harder work than Check. It stays quick as long as only a
// few operations of a history have an unknown outcome.
func CheckController(history []ControllerOperation, timeout time.Duration) Result {
	var end int64
	for _, op := range history {
		end = max(end, op.Call, op.Return)
	}
	var ops []porcupine.Operation
	for _, op := range history {
		if op.Unknown && op.Command.ReadOnly() {
			continue // it changed nothing, and nobody saw an answer
		}
		ret := op.Return
		if op.Unknown {
			ret = end + 1 // see toPorcupine
		}
		ops = append(ops, porcupine.Operation{
			ClientId: op.Client,
			Input:    op.Command,
			Call:     op.Call,
			Output:   controllerOutput{config: op.Config, err: op.Err, unknown: op.Unknown},
			Return:   ret,
			Metadata: op.Note,
		})
	}
	return check(ControllerModel, ops, timeout)
}

type controllerOutput struct {
	config  shard.Config
	err     error
	unknown bool
}

// controllerState is the state of the single controller that a history is
// compared with.
type controllerState struct {
	configs shard.History
	sum     uint64 // a hash of the changes that led here
}

// ControllerModel is the Porcupine model of the shard controller: a single
// copy of it that never fails, works on one command at a time and never gets
// a command twice. It is shard.History, the same rules the real controller
// follows, without Raft, retries, sessions or snapshots.
var ControllerModel = porcupine.Model{
	Init: func() any { return controllerState{configs: shard.NewHistory()} },
	Step: func(st, in, out any) (bool, any) {
		s, cmd, o := st.(controllerState), in.(shard.Command), out.(controllerOutput)
		want, err := s.configs.Answer(cmd)
		if !o.unknown && (errorText(err) != errorText(o.err) || err == nil && !want.Equal(o.config)) {
			return false, s
		}
		if err != nil || cmd.ReadOnly() {
			return true, s
		}
		h := fnv.New64a()
		fmt.Fprintf(h, "%x %v %d %v", s.sum, cmd.Op, cmd.Group, cmd.Groups) // fmt prints maps sorted
		// Clip: another order of the operations may extend the same history.
		return true, controllerState{configs: append(slices.Clip(s.configs), want), sum: h.Sum64()}
	},
	Equal: func(a, b any) bool {
		x, y := a.(controllerState), b.(controllerState)
		return x.sum == y.sum && slices.EqualFunc(x.configs, y.configs, shard.Config.Equal)
	},
	Hash: func(st any) uint64 { return st.(controllerState).sum },
	DescribeOperation: func(in, out any) string {
		o := out.(controllerOutput)
		switch {
		case o.unknown:
			return fmt.Sprintf("%v → no answer (unknown outcome)", in)
		case o.err != nil:
			return fmt.Sprintf("%v → %v", in, o.err)
		default:
			return fmt.Sprintf("%v → %v", in, o.config)
		}
	},
	DescribeState: func(st any) string {
		configs := st.(controllerState).configs
		return configs[len(configs)-1].String()
	},
	DescribeOperationMetadata: describeNote,
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
