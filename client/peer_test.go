package client_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/group"
)

func TestPeer(t *testing.T) {
	q, _ := startSharded(t, 3, 1, 2)
	eventually(t, func() string {
		for id := uint64(1); id <= 3; id++ {
			if q.Groups[1].Node(id).Status().Config != 1 {
				return "group 1 has no configuration"
			}
		}
		return ""
	})
	p, err := client.NewPeer(client.Options{Servers: q.Groups[1].URLs(), Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	piece := group.Piece{MoveID: group.MoveID{Config: 2, Shard: 63}, From: 2, To: 1, Sum: 1 << 63, Total: 100, Offset: 7, Data: []byte("some of it")}
	var wg sync.WaitGroup
	for range 8 { // whichever node they ask first, the leader answers
		wg.Go(func() {
			if r, err := p.Send(ctx, piece); err != nil || r != (group.Receipt{Config: 1}) {
				t.Errorf("Send = %+v, %v; want a receipt from configuration 1", r, err)
			}
		})
	}
	wg.Wait()
	q.Groups[1].StopNode(q.Groups[1].Leader())
	if r, err := p.Send(ctx, piece); err != nil || r.Config != 1 {
		t.Errorf("Send after the leader stopped = %+v, %v", r, err)
	}
	piece.To = 3
	if _, err := p.Send(ctx, piece); code(err) != http.StatusConflict || !strings.Contains(err.Error(), "it is for group 3, and this is group 1") {
		t.Errorf("a piece for another group: %v", err)
	}
	piece.Offset = 1000
	if _, err := p.Send(ctx, piece); code(err) != http.StatusBadRequest {
		t.Errorf("a piece that does not fit: %v", err)
	}

	odd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("hello")) }))
	defer odd.Close()
	p, err = client.NewPeer(client.Options{Servers: []string{odd.URL}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Send(ctx, piece); err == nil || !strings.Contains(err.Error(), "is not a receipt") {
		t.Errorf("an answer that is not a receipt: %v", err)
	}
	if _, err := client.NewPeer(client.Options{}); err == nil {
		t.Error("NewPeer without servers succeeded")
	}
}
