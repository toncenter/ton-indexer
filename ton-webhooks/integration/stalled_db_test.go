//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

// stallProxy forwards TCP to the service database. stall freezes the existing
// connections without closing them, as a primary that stops answering does;
// connections opened afterwards work.
type stallProxy struct {
	listener net.Listener
	mu       sync.Mutex
	stalled  *atomic.Bool // shared by the connections accepted so far
	closed   chan struct{}
}

func newStallProxy(t *testing.T, upstream string) *stallProxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	storeOK(t, err)
	p := &stallProxy{listener: l, stalled: &atomic.Bool{}, closed: make(chan struct{})}
	pump := func(dst, src net.Conn, stalled *atomic.Bool) {
		defer dst.Close()
		defer src.Close()
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if stalled.Load() {
				<-p.closed // keep both sockets open and silent
				return
			}
			if n > 0 {
				if _, e := dst.Write(buf[:n]); e != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", upstream)
			if err != nil {
				_ = c.Close()
				continue
			}
			p.mu.Lock()
			stalled := p.stalled
			p.mu.Unlock()
			go pump(up, c, stalled)
			go pump(c, up, stalled)
		}
	}()
	t.Cleanup(func() { close(p.closed); _ = l.Close() })
	return p
}
func (p *stallProxy) stall() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stalled.Store(true)
	p.stalled = &atomic.Bool{}
}

// statement_timeout is enforced by the server. A server that stops answering
// must not hang the worker: its store calls carry their own deadline.
func TestWorkerRecoversFromStalledServiceConnections(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	bg := context.Background()
	upstream := testAddress("SERVICE", "18432")
	proxy := newStallProxy(t, upstream)
	pool, err := database.OpenService(bg, strings.Replace(f.pool.Config().ConnString(), upstream, proxy.listener.Addr().String(), 1))
	storeOK(t, err)
	t.Cleanup(pool.Close)
	state, err := store.New(pool, f.key)
	storeOK(t, err)
	delivered := make(chan string, 16)
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		var e delivery.Envelope
		if err := json.Unmarshal(a.Body, &e); err != nil {
			t.Error(err)
		}
		delivered <- e.Data.SubscriptionID
		return store.Result{StatusCode: 204}, nil
	})
	wait := func(id string, limit time.Duration) bool {
		deadline := time.After(limit)
		for {
			select {
			case got := <-delivered:
				if got == id {
					return true
				}
			case <-deadline:
				return false
			}
		}
	}
	first := f.create(t, "first")
	_, err = f.s.Resume(bg, ref(first))
	storeOK(t, err)
	stop := runWorker(t, &worker.Worker{Store: state, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "stalled", Enabled: func() bool { return true }, Budgets: worker.DefaultBudgets()})
	if !wait(first.ID, 8*time.Second) {
		t.Fatal("no delivery before the stall")
	}
	// Stall idle pooled connections: the scheduler picks them up next.
	eventually(t, func() bool { return f.get(t, first).Cursor == complete(103) })
	time.Sleep(200 * time.Millisecond)
	proxy.stall()
	second, err := f.s.CreatePaused(bg, createCommand("bob", "second"))
	storeOK(t, err)
	_, err = f.s.Resume(bg, ref(second))
	storeOK(t, err)
	if !wait(second.ID, 40*time.Second) {
		t.Fatal("worker did not recover from stalled service connections")
	}
	stop()
}
