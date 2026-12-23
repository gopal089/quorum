// Package checker checks recorded client histories of the key-value store
// (Check) and of the shard controller (CheckController) for linearizability,
// using Porcupine (https://github.com/anishathalye/porcupine).
//
// A history is linearizable if every operation can be given one instant,
// somewhere between the moment its client sent it and the moment the client
// got the answer, such that doing all the operations one by one in that
// order, on a plain single-copy map, produces exactly the answers the
// clients saw. That is the promise "the cluster behaves like one copy of the
// data, and once a write is acknowledged everyone sees it".
package checker

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
)

// Kind is the kind of a key-value operation.
type Kind uint8

// The operations of the key-value store.
const (
	Put Kind = iota + 1
	Get
	Append
	Delete
)

func (k Kind) String() string {
	switch k {
	case Put:
		return "put"
	case Get:
		return "get"
	case Append:
		return "append"
	case Delete:
		return "delete"
	default:
		return fmt.Sprintf("Kind(%d)", uint8(k))
	}
}

// Operation is one client operation as the client saw it: what it asked,
// when, and what answer it got back, when.
type Operation struct {
	Client int // client number, from 0
	Kind   Kind
	Key    string
	Value  string // what PUT or APPEND writes

	// The answer, unless Unknown.
	Found  bool   // GET: whether the key existed; PUT, APPEND, DELETE: whether it existed before
	Output string // GET: the value read
	// Unknown means the client gave up waiting. The operation may have taken
	// effect (at any moment after Call) or not at all.
	Unknown bool

	// Call is when the client sent the operation, Return when it got the
	// answer, in any units that only go up. Return is ignored if Unknown.
	Call, Return int64

	// Note is shown next to the operation in the visualization, for example
	// the simulated ticks and the request number.
	Note string
}

// Result is the outcome of Check or CheckController.
type Result struct {
	// Linearizable is false if the checker proved the history is not
	// linearizable.
	Linearizable bool
	// TimedOut means the checker gave up before deciding. Linearizable is
	// then true: no violation was found, but none was ruled out either.
	TimedOut bool
	// Operations is how many operations were checked (reads whose outcome is
	// unknown are left out: they constrain nothing).
	Operations int
	// BadKeys lists the keys whose operations cannot be explained, when the
	// history is not linearizable. (The shard controller has no keys.)
	BadKeys []string

	model porcupine.Model
	info  porcupine.LinearizationInfo
}

// Check checks history for linearizability, giving up after timeout (0
// means no limit).
func Check(history []Operation, timeout time.Duration) Result {
	ops := toPorcupine(history)
	r := check(Model, ops, timeout)
	if !r.Linearizable {
		// Say which keys broke: check each key on its own.
		for _, part := range Model.Partition(ops) {
			if porcupine.CheckOperationsTimeout(Model, part, timeout) == porcupine.Illegal {
				r.BadKeys = append(r.BadKeys, part[0].Input.(input).key)
			}
		}
	}
	return r
}

func check(model porcupine.Model, ops []porcupine.Operation, timeout time.Duration) Result {
	res, info := porcupine.CheckOperationsVerbose(model, ops, timeout)
	return Result{
		Linearizable: res != porcupine.Illegal,
		TimedOut:     res == porcupine.Unknown,
		Operations:   len(ops),
		model:        model,
		info:         info,
	}
}

// Visualize writes Porcupine's interactive HTML view of the checked history
// to path. For a history that is not linearizable it shows, per key, the
// longest valid ordering the checker found and the operation that could not
// be fitted in.
func (r Result) Visualize(path string) (err error) {
	defer func() {
		// To draw the states, Porcupine goes through the ordering again, and
		// it panics if the model does not agree with itself. That is what a
		// bug such as a loop over a map in shard.History leads to, and just
		// then the rest of the report matters.
		if p := recover(); p != nil {
			err = fmt.Errorf("checker: cannot draw the history, because the model gave different answers the second time: %v", p)
		}
	}()
	return porcupine.VisualizePath(r.model, r.info, path)
}

type input struct {
	kind       Kind
	key, value string
}

type output struct {
	found   bool
	value   string
	unknown bool
}

// state is the value of one key in the single-copy map the history must be
// explainable by.
type state struct {
	exists bool
	value  string
}

// toPorcupine converts a history to Porcupine operations. An operation with
// an unknown outcome is given a return time just after the last event of
// the history: it may take effect at any moment after its call, or never
// (taking effect after everything else is the same, for this history, as
// never taking effect).
func toPorcupine(history []Operation) []porcupine.Operation {
	var end int64
	for _, op := range history {
		end = max(end, op.Call, op.Return)
	}
	var ops []porcupine.Operation
	for _, op := range history {
		if op.Unknown && op.Kind == Get {
			continue
		}
		ret := op.Return
		if op.Unknown {
			ret = end + 1
		}
		ops = append(ops, porcupine.Operation{
			ClientId: op.Client,
			Input:    input{kind: op.Kind, key: op.Key, value: op.Value},
			Call:     op.Call,
			Output:   output{found: op.Found, value: op.Output, unknown: op.Unknown},
			Return:   ret,
			Metadata: op.Note,
		})
	}
	return ops
}

// Model is the Porcupine model of the key-value store. Keys never affect
// each other, so a history is checked one key at a time (Partition), which
// keeps the search small.
var Model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			k := op.Input.(input).key
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(byKey))
		for _, k := range slices.Sorted(maps.Keys(byKey)) {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() any { return state{} },
	Step: func(st, in, out any) (bool, any) {
		s, i, o := st.(state), in.(input), out.(output)
		switch i.kind {
		case Get:
			ok := o.unknown || (o.found == s.exists && (!o.found || o.value == s.value))
			return ok, s
		case Put:
			return o.unknown || o.found == s.exists, state{exists: true, value: i.value}
		case Append:
			return o.unknown || o.found == s.exists, state{exists: true, value: s.value + i.value}
		case Delete:
			return o.unknown || o.found == s.exists, state{}
		default:
			return false, s
		}
	},
	DescribeOperation: func(in, out any) string {
		i, o := in.(input), out.(output)
		var answer string
		switch {
		case o.unknown:
			answer = "no answer (unknown outcome)"
		case i.kind == Get && !o.found:
			answer = "missing"
		case i.kind == Get:
			answer = fmt.Sprintf("%q", o.value)
		case o.found:
			answer = "ok (key existed)"
		default:
			answer = "ok (key was new)"
		}
		switch i.kind {
		case Put, Append:
			return fmt.Sprintf("%s(%s, %q) → %s", i.kind, i.key, i.value, answer)
		default:
			return fmt.Sprintf("%s(%s) → %s", i.kind, i.key, answer)
		}
	},
	DescribeState: func(st any) string {
		s := st.(state)
		if !s.exists {
			return "(missing)"
		}
		return fmt.Sprintf("%q", s.value)
	},
	DescribeOperationMetadata: describeNote,
}

// describeNote shows an operation's Note in the visualization.
func describeNote(info any) string {
	s, _ := info.(string)
	return s
}

// SortByCall orders a history by call time (then return time), which is how
// Porcupine and people like to read it.
func SortByCall(history []Operation) {
	slices.SortStableFunc(history, func(a, b Operation) int {
		return cmp.Or(cmp.Compare(a.Call, b.Call), cmp.Compare(a.Return, b.Return))
	})
}
