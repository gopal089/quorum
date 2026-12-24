// Package testport gives tests TCP ports that stay theirs, for servers that
// start later, or stop and start again on the same port.
//
// The usual trick, to listen on port 0 and close the listener again, only
// finds a port that was free a moment ago. The system may then give it to
// anybody who asks: another test that looks for a port, or just an outgoing
// connection. With enough tests running at the same time, that happens.
//
// The ports from here come from a range that systems do not pick from by
// themselves (Linux starts at 32768, macOS at 49152), and each test process
// has blocks of them for itself.
package testport

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
)

const (
	firstPort = 20000
	blocks    = 120
	blockSize = 100
)

// mine is the block that this process now hands out ports from.
var mine struct {
	sync.Mutex
	next, end int
	// claims holds a listener on the first port of every block this process
	// ever had. That is how the other processes see that it is taken.
	claims []net.Listener
}

// Addr returns an address on 127.0.0.1 with a port that nobody uses. It does
// not return the same one twice, and neither does it in any other process
// that runs at the same time.
func Addr(t testing.TB) string {
	t.Helper()
	mine.Lock()
	defer mine.Unlock()
	for {
		for mine.next < mine.end {
			addr := address(mine.next)
			mine.next++
			if l, err := net.Listen("tcp", addr); err == nil { // not in use by another program
				l.Close()
				return addr
			}
		}
		if err := claimBlock(); err != nil {
			t.Fatal(err)
		}
	}
}

// claimBlock takes the next free block, starting at a random one.
func claimBlock() error {
	start := rand.IntN(blocks)
	for i := range blocks {
		port := firstPort + (start+i)%blocks*blockSize
		if l, err := net.Listen("tcp", address(port)); err == nil {
			mine.claims = append(mine.claims, l)
			mine.next, mine.end = port+1, port+blockSize
			return nil
		}
	}
	return errors.New("testport: all blocks of ports are taken")
}

func address(port int) string { return fmt.Sprintf("127.0.0.1:%d", port) }
