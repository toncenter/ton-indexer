package strict

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// StrictKVPool reuses pinned physical connections between snapshots only.
// Each checkout starts with a fresh watermark. A lost connection is discarded,
// never reconnected midway through a snapshot. Sentinel discovery happens at
// snapshot boundaries and validation; it never routes individual data commands.
type StrictKVPool struct {
	mu         sync.Mutex
	resolveMu  sync.Mutex
	url        string
	maxIdle    int
	idle       []*StrictKVSession
	closed     bool
	sentinels  []*redis.SentinelClient
	masterName string
	preferred  int
	generation uint64
}

func NewStrictKVPool(url string, maxIdle int) (*StrictKVPool, error) {
	if _, err := redis.ParseURL(url); err != nil {
		return nil, errors.New("invalid direct Kvrocks URL")
	}
	if maxIdle < 1 {
		return nil, errors.New("invalid Kvrocks idle pool size")
	}
	return &StrictKVPool{url: url, maxIdle: maxIdle}, nil
}

// NewStrictKVPoolWithSentinel uses the URL's data credentials, database and TLS
// options, replacing its address with the master discovered through Sentinel.
// Sentinel endpoints are trusted private, unauthenticated Redis endpoints.
func NewStrictKVPoolWithSentinel(rawURL string, maxIdle int, addresses []string, masterName string) (*StrictKVPool, error) {
	p, err := NewStrictKVPool(rawURL, maxIdle)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") {
		return nil, errors.New("Kvrocks Sentinel requires a Redis data URL")
	}
	if len(addresses) == 0 || masterName == "" {
		return nil, errors.New("Kvrocks Sentinel addresses and master name are required")
	}
	for _, addr := range addresses {
		host, port, err := net.SplitHostPort(addr)
		n, portErr := strconv.Atoi(port)
		if err != nil || host == "" || portErr != nil || n < 1 || n > 65535 {
			return nil, errors.New("invalid Kvrocks Sentinel address")
		}
	}
	p.masterName = masterName
	for _, addr := range addresses {
		p.sentinels = append(p.sentinels, redis.NewSentinelClient(&redis.Options{
			Addr: addr, MaxRetries: -1, DialTimeout: time.Second, ReadTimeout: time.Second,
			WriteTimeout: time.Second, ContextTimeoutEnabled: true,
		}))
	}
	return p, nil
}

func (p *StrictKVPool) target(ctx context.Context) (string, uint64, error) {
	// Serialize discoveries so a slow, older reply cannot replace a newer one.
	p.resolveMu.Lock()
	defer p.resolveMu.Unlock()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return "", 0, errors.New("Kvrocks pool closed")
	}
	current, generation := p.url, p.generation
	p.mu.Unlock()
	if len(p.sentinels) == 0 {
		return current, generation, nil
	}
	for n := range p.sentinels {
		i := (p.preferred + n) % len(p.sentinels)
		addr, err := p.sentinels[i].GetMasterAddrByName(ctx, p.masterName).Result()
		if err != nil || len(addr) != 2 || addr[0] == "" {
			continue
		}
		port, err := strconv.Atoi(addr[1])
		if err != nil || port < 1 || port > 65535 {
			continue
		}
		u, _ := url.Parse(current) // Validated by the constructor.
		u.Host = net.JoinHostPort(addr[0], addr[1])
		resolved := u.String()
		p.preferred = i
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return "", 0, errors.New("Kvrocks pool closed")
		}
		var old []*StrictKVSession
		if resolved != p.url {
			p.url = resolved
			p.generation++
			old, p.idle = p.idle, nil
		}
		generation = p.generation
		p.mu.Unlock()
		for _, s := range old {
			_ = s.closePhysical()
		}
		return resolved, generation, nil
	}
	return "", 0, fmt.Errorf("%w: Kvrocks Sentinel master unavailable", ErrSourceNotReady)
}

func (p *StrictKVPool) current(generation uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.closed && generation == p.generation
}

func (p *StrictKVPool) nextSentinel() {
	p.resolveMu.Lock()
	defer p.resolveMu.Unlock()
	if len(p.sentinels) > 0 {
		p.preferred = (p.preferred + 1) % len(p.sentinels)
	}
}

func (p *StrictKVPool) Open(ctx context.Context) (*StrictKVSession, error) {
	target, generation, err := p.target(ctx)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	if p.closed || p.generation != generation {
		p.mu.Unlock()
		return nil, fmt.Errorf("%w: Kvrocks target changed", ErrSourceNotReady)
	}
	var s *StrictKVSession
	if n := len(p.idle); n > 0 {
		s = p.idle[n-1]
		p.idle = p.idle[:n-1]
	}
	p.mu.Unlock()
	if s != nil {
		s = &StrictKVSession{client: s.client, conn: s.conn}
		if s.head, err = s.watermark(ctx); err != nil {
			// An idle socket may have died with a node restart or idle timeout.
			// That says nothing about the node: discard it and dial afresh.
			_ = s.closePhysical()
			s = nil
		}
	}
	if s == nil {
		if s, err = OpenStrictKV(ctx, target); err != nil {
			p.nextSentinel()
			return nil, err
		}
	}
	s.pool = p
	s.generation = generation
	if len(p.sentinels) > 0 {
		if err = s.checkMaster(ctx); err != nil {
			p.nextSentinel()
			_ = s.closePhysical()
			return nil, err
		}
	}
	if !p.current(generation) {
		_ = s.closePhysical()
		return nil, fmt.Errorf("%w: Kvrocks target changed", ErrSourceNotReady)
	}
	return s, nil
}
func (p *StrictKVPool) put(s *StrictKVSession) error {
	p.mu.Lock()
	if !p.closed && !s.broken && s.generation == p.generation && len(p.idle) < p.maxIdle {
		p.idle = append(p.idle, s)
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	return s.closePhysical()
}

// Checked-out sessions are closed when their bounded snapshots finish.
func (p *StrictKVPool) Close() {
	p.mu.Lock()
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, s := range idle {
		_ = s.closePhysical()
	}
	for _, sentinel := range p.sentinels {
		_ = sentinel.Close()
	}
}
