//go:build js && wasm

// Command quorum-wasm is the browser demo's bridge between Go and
// JavaScript. Compiled with GOOS=js GOARCH=wasm, it creates one demo.Session
// and puts a global object named quorum on the page:
//
//	quorum.ticksPerSecond        how fast to call step
//	quorum.defaultSeed           the seed every visitor starts with
//	quorum.start(seed)           start a new cluster
//	quorum.step()                advance the cluster by one tick
//	quorum.state()               what to draw, as JSON (demo.State)
//	quorum.check()               run the linearizability check, as JSON
//	quorum.killLeader()          the visitor's controls. Each returns ""
//	quorum.kill(id)              on success, or the reason it could not
//	quorum.restart(id)           be done. restart(0) restarts the node
//	quorum.cut()                 that has been down the longest.
//	quorum.heal()
//	quorum.put(key, value)
//	quorum.get(key)
//
// It contains no logic of its own: every function calls one method of
// demo.Session.
package main

import (
	"encoding/json"
	"syscall/js"

	"github.com/gopal089/quorum/internal/demo"
)

func main() {
	var s *demo.Session

	// action wraps one of the visitor's controls.
	action := func(do func(args []js.Value) error) js.Func {
		return js.FuncOf(func(_ js.Value, args []js.Value) any {
			if err := do(args); err != nil {
				return err.Error()
			}
			return ""
		})
	}
	id := func(args []js.Value) uint64 { return uint64(args[0].Int()) }

	js.Global().Set("quorum", js.ValueOf(map[string]any{
		"ticksPerSecond": demo.TicksPerSecond,
		"defaultSeed":    demo.DefaultSeed,
		"start": action(func(args []js.Value) (err error) {
			s, err = demo.New(int64(args[0].Int()))
			return err
		}),
		"step": js.FuncOf(func(js.Value, []js.Value) any {
			s.Step()
			return nil
		}),
		"state": js.FuncOf(func(js.Value, []js.Value) any { return toJSON(s.State()) }),
		"check": js.FuncOf(func(js.Value, []js.Value) any { return toJSON(s.Check()) }),

		"killLeader": action(func([]js.Value) error { return s.KillLeader() }),
		"kill":       action(func(args []js.Value) error { return s.Kill(id(args)) }),
		"restart":    action(func(args []js.Value) error { return s.Restart(id(args)) }),
		"cut":        action(func([]js.Value) error { return s.Cut() }),
		"heal":       action(func([]js.Value) error { return s.Heal() }),
		"put":        action(func(args []js.Value) error { return s.Put(args[0].String(), args[1].String()) }),
		"get":        action(func(args []js.Value) error { return s.Get(args[0].String()) }),
	}))

	select {} // keep the program alive: the page calls into it
}

func toJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		// Unreachable: demo's types hold only strings, numbers and bools.
		return "null"
	}
	return string(b)
}
