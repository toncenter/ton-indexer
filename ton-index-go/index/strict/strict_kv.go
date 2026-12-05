package strict

import (
	"context"
	"fmt"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

const FinalizedWatermarkKey = "ton-index:v1:progress:finalized_mc_seqno"

// StrictKVSession owns exactly one physical connection to a direct Kvrocks URL.
// No command routing, retries, master refill or address-book script.
// Even a reconnect to the same address invalidates it: a fresh session must
// check the new node's watermark and rebuild all unsaved payloads.
type StrictKVSession struct {
	client     *redis.Client
	conn       *redis.Conn
	head       int32
	pool       *StrictKVPool
	release    sync.Once
	broken     bool
	generation uint64
}

func OpenStrictKV(ctx context.Context, url string) (*StrictKVSession, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("invalid direct Kvrocks URL")
	}
	opts.MaxRetries = -1
	opts.PoolSize = 1
	opts.MinIdleConns = 0
	opts.ConnMaxLifetime = 0
	opts.ConnMaxIdleTime = 0
	opts.ContextTimeoutEnabled = true
	opts.DialTimeout = 3 * time.Second
	opts.ReadTimeout = 3 * time.Second
	opts.WriteTimeout = 3 * time.Second
	// The stock dialer retains TLS and URL network semantics.
	dial := redis.NewDialer(opts)
	var dialed atomic.Bool
	opts.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if !dialed.CompareAndSwap(false, true) {
			return nil, fmt.Errorf("%w: pinned Kvrocks connection lost", ErrSourceNotReady)
		}
		return dial(ctx, network, addr)
	}
	client := redis.NewClient(opts)
	s := &StrictKVSession{client: client, conn: client.Conn()}
	head, err := s.watermark(ctx)
	if err != nil {
		s.Close()
		return nil, err
	}
	s.head = head
	return s, nil
}

func (s *StrictKVSession) Head() int32 { return s.head }
func (s *StrictKVSession) Close() (err error) {
	s.release.Do(func() {
		if s.pool != nil {
			err = s.pool.put(s)
		} else {
			err = s.closePhysical()
		}
	})
	return err
}
func (s *StrictKVSession) closePhysical() error {
	_ = s.conn.Close()
	return s.client.Close()
}

func (s *StrictKVSession) watermark(ctx context.Context) (int32, error) {
	value, err := s.conn.Get(ctx, FinalizedWatermarkKey).Result()
	if err != nil {
		s.broken = true
		return 0, fmt.Errorf("%w: Kvrocks watermark unavailable: %v", ErrSourceNotReady, err)
	}
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: invalid Kvrocks watermark", ErrSourceNotReady)
	}
	return int32(n), nil
}

// Check must succeed before the caller accepts any result (including an empty
// filtered page). The same connection prevents a hidden switch between reads.
func (s *StrictKVSession) Check(ctx context.Context, requiredMC int32) error {
	if s.pool != nil && len(s.pool.sentinels) > 0 {
		_, generation, err := s.pool.target(ctx)
		if err != nil || generation != s.generation {
			s.broken = true
			return fmt.Errorf("%w: Kvrocks master changed or discovery unavailable", ErrSourceNotReady)
		}
		if err := s.checkMaster(ctx); err != nil {
			s.pool.nextSentinel()
			return err
		}
	}
	head, err := s.watermark(ctx)
	if err != nil {
		return err
	}
	if head < s.head || head < requiredMC {
		return fmt.Errorf("%w: Kvrocks head rolled back", ErrSourceNotReady)
	}
	if s.pool != nil && !s.pool.current(s.generation) {
		s.broken = true
		return fmt.Errorf("%w: Kvrocks target changed", ErrSourceNotReady)
	}
	return nil
}

func (s *StrictKVSession) checkMaster(ctx context.Context) error {
	cmd := redis.NewSliceCmd(ctx, "ROLE")
	err := s.conn.Process(ctx, cmd)
	role := cmd.Val()
	if err != nil || len(role) == 0 || role[0] != "master" {
		s.broken = true
		return fmt.Errorf("%w: Kvrocks node is not the current master", ErrSourceNotReady)
	}
	return nil
}

func (s *StrictKVSession) payloads(ctx context.Context, table string, hashes []models.HashType) (map[string]string, error) {
	keys := make([]string, 0, len(hashes))
	ids := make([]string, 0, len(hashes))
	seen := map[models.HashType]bool{}
	for _, h := range hashes {
		if seen[h] {
			continue
		}
		seen[h] = true
		ids = append(ids, string(h))
		keys = append(keys, "ton-index:v1:"+table+":"+string(h)+":payload")
	}
	result := make(map[string]string, len(keys))
	// Keep commands bounded even for a transaction with many outgoing messages.
	for start := 0; start < len(keys); start += 256 {
		end := min(start+256, len(keys))
		values, err := s.conn.MGet(ctx, keys[start:end]...).Result()
		if err != nil {
			s.broken = true
			return nil, fmt.Errorf("%w: Kvrocks payload read: %v", ErrSourceNotReady, err)
		}
		for i, v := range values {
			if v == nil {
				continue
			}
			str, ok := v.(string)
			if !ok {
				return nil, fmt.Errorf("%w: invalid Kvrocks payload", ErrSourceNotReady)
			}
			result[ids[start+i]] = str
		}
	}
	return result, nil
}

func (s *StrictKVSession) messageContents(ctx context.Context, hashes []models.HashType) (map[models.HashType]*models.MessageContent, error) {
	p, err := s.payloads(ctx, "message_contents", hashes)
	if err != nil {
		return nil, err
	}
	contents, err := rowdata.DecodeMessageContents(p)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSourceNotReady, err)
	}
	for id := range p {
		if contents[models.HashType(id)] == nil {
			return nil, fmt.Errorf("%w: message content hash mismatch", ErrSourceNotReady)
		}
	}
	return contents, nil
}

func (s *StrictKVSession) accountStates(ctx context.Context, hashes []models.HashType) (map[models.HashType]*models.AccountState, error) {
	p, err := s.payloads(ctx, "account_states", hashes)
	if err != nil {
		return nil, err
	}
	states, err := rowdata.DecodeAccountStates(p)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSourceNotReady, err)
	}
	for id := range p {
		if states[models.HashType(id)] == nil {
			return nil, fmt.Errorf("%w: account state hash mismatch", ErrSourceNotReady)
		}
	}
	return states, nil
}
