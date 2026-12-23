package sim

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/replica"
)

// kvService is the key-value store. Its clients put, append to, get and
// delete a few keys.
type kvService struct {
	keys int // how many different keys
}

type kvReplica = untyped[kv.Command, kv.Result, *kv.Store]

func (kvService) boot(cfg replica.Config) (anyReplica, error) {
	rep, err := replica.New(cfg)
	if err != nil {
		return nil, err
	}
	return kvReplica{rep.Machine, rep.Store()}, nil
}

func (s kvService) pick(rng *rand.Rand, client, seq uint64) any {
	roll := rng.IntN(10)
	key := fmt.Sprintf("k%d", rng.IntN(s.keys))
	cmd := kv.Command{Key: key, ClientID: client, Seq: seq}
	// Every written value is unique, so the checker can tell writes apart.
	token := []byte(fmt.Sprintf("%d.%d;", client, seq))
	switch {
	case roll < 3:
		cmd.Op, cmd.Value = kv.OpPut, token
	case roll < 6:
		cmd.Op, cmd.Value = kv.OpAppend, token
	case roll < 9:
		cmd.Op = kv.OpGet
	default:
		cmd.Op = kv.OpDelete
	}
	return cmd
}

func (kvService) stateName() string { return "key-value store" }

func (kvService) describe(cmd any) string { return describeCommand(cmd.(kv.Command)) }

func (kvService) describeEntry(data []byte) string { return DescribeEntry(data) }

func (kvService) describeAnswer(cmd, res any, _ error) string {
	r := res.(kv.Result)
	switch {
	case cmd.(kv.Command).Op != kv.OpGet:
		return "ok"
	case r.Found:
		return fmt.Sprintf("%q", r.Value)
	default:
		return "missing"
	}
}

// isAnswer: every error of the store is one that a correct client and
// cluster never cause.
func (kvService) isAnswer(error) bool { return false }

func (kvService) sender(data []byte) (client, seq uint64) {
	var cmd kv.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return 0, 0
	}
	return cmd.ClientID, cmd.Seq
}

func (kvService) applied(*Sim, *simNode, bool) {}

func (kvService) check(history []clientRecord, timeout time.Duration) checker.Result {
	return checker.Check(kvHistory(history), timeout)
}

// kvHistory puts what the clients saw in the checker's terms.
func kvHistory(history []clientRecord) []checker.Operation {
	kinds := map[kv.Op]checker.Kind{kv.OpPut: checker.Put, kv.OpGet: checker.Get, kv.OpAppend: checker.Append, kv.OpDelete: checker.Delete}
	out := make([]checker.Operation, len(history))
	for i, r := range history {
		cmd := r.cmd.(kv.Command)
		out[i] = checker.Operation{Client: r.client, Kind: kinds[cmd.Op], Key: cmd.Key, Value: string(cmd.Value),
			Unknown: r.unknown, Call: r.call, Return: r.ret, Note: r.note}
		if res, ok := r.res.(kv.Result); ok {
			out[i].Found = res.Found
			if cmd.Op == kv.OpGet {
				out[i].Output = string(res.Value)
			}
		}
	}
	return out
}

// DescribeEntry names a key-value log entry's command for the story, such
// as `c2's put(k1, "2.5;")`, or "a no-op".
func DescribeEntry(data []byte) string {
	if len(data) == 0 {
		return "a no-op"
	}
	var cmd kv.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return fmt.Sprintf("%q", data)
	}
	who := ""
	if cmd.ClientID != 0 {
		who = fmt.Sprintf("c%d's ", cmd.ClientID)
	}
	return who + describeCommand(cmd)
}

// describeCommand writes a command like put(k1, "2.5;") or get(k1).
func describeCommand(cmd kv.Command) string {
	op := strings.ToLower(cmd.Op.String())
	switch cmd.Op {
	case kv.OpPut, kv.OpAppend:
		return fmt.Sprintf("%s(%s, %q)", op, cmd.Key, cmd.Value)
	default:
		return fmt.Sprintf("%s(%s)", op, cmd.Key)
	}
}
