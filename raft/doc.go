// Package raft is the pure Raft consensus state machine (Figure 2 of the Raft paper): no network, disk or clock inside; callers drive it through Tick, Step, Propose, Ready and Advance.
package raft
