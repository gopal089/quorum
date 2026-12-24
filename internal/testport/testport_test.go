package testport

import (
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// TestAddr takes more ports than fit in one block, here and in two other
// processes at the same time, and expects all of them to be different and
// usable.
func TestAddr(t *testing.T) {
	const n = 150
	if os.Getenv("TESTPORT_CHILD") == "1" {
		var addrs []string
		for range n {
			addrs = append(addrs, Addr(t))
		}
		os.Stdout.WriteString("ports: " + strings.Join(addrs, " ") + "\n")
		os.Stdin.Read(make([]byte, 1)) // keep them until the parent has taken its own
		return
	}
	seen := make(map[string]string)
	add := func(who string, addrs []string) {
		if len(addrs) != n {
			t.Fatalf("%s got %d addresses, want %d", who, len(addrs), n)
		}
		for _, a := range addrs {
			if other, dup := seen[a]; dup {
				t.Errorf("%s got %s, which %s has", who, a, other)
			}
			seen[a] = who
		}
	}
	for _, who := range []string{"child 1", "child 2"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestAddr$")
		cmd.Env = append(os.Environ(), "TESTPORT_CHILD=1")
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer cmd.Wait()
		defer stdin.Close()
		buf := make([]byte, 0, 1<<16)
		for !strings.Contains(string(buf), "\n") {
			k, err := stdout.Read(buf[len(buf):cap(buf)])
			if err != nil {
				t.Fatalf("%s: %v after %q", who, err, buf)
			}
			buf = buf[:len(buf)+k]
		}
		line, _, _ := strings.Cut(string(buf), "\n")
		add(who, strings.Fields(strings.TrimPrefix(line, "ports: ")))
	}
	var own []string
	for range n {
		own = append(own, Addr(t))
	}
	add("the test", own)
	for _, a := range own {
		l, err := net.Listen("tcp", a)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
	}
}
