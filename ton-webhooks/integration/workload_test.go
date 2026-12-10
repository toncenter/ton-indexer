//go:build integration

package integration

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
	"github.com/toncenter/ton-indexer/ton-webhooks/migrations"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type benchTrace struct {
	count   atomic.Int64
	mu      sync.Mutex
	commits []float64
}
type benchQuery struct {
	start  time.Time
	commit bool
}

func (b *benchTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	b.count.Add(1)
	return context.WithValue(ctx, benchQuery{}, benchQuery{time.Now(), strings.EqualFold(strings.TrimSpace(d.SQL), "commit")})
}
func (b *benchTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	q, _ := ctx.Value(benchQuery{}).(benchQuery)
	if q.commit {
		b.mu.Lock()
		b.commits = append(b.commits, float64(time.Since(q.start).Microseconds())/1000)
		b.mu.Unlock()
	}
}
func benchPool(t *testing.T, p *pgxpool.Pool, c *benchTrace) *pgxpool.Pool {
	t.Helper()
	cfg := p.Config()
	cfg.ConnConfig.Tracer = c
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	storeOK(t, err)
	t.Cleanup(pool.Close)
	return pool
}
func percentile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return 0
	}
	v = append([]float64(nil), v...)
	sort.Float64s(v)
	return v[int(float64(len(v)-1)*q)]
}
func quantiles(v []float64) map[string]float64 {
	return map[string]float64{"p50": percentile(v, .50), "p95": percentile(v, .95), "p99": percentile(v, .99)}
}
func cpuSeconds() float64 {
	var r syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &r)
	return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
}
func rssBytes() uint64 {
	raw, _ := os.ReadFile("/proc/self/status")
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			v := strings.Fields(line)
			n, _ := strconv.ParseUint(v[1], 10, 64)
			return n * 1024
		}
	}
	return 0
}
func benchWAL(t *testing.T, p *pgxpool.Pool) float64 {
	t.Helper()
	var n float64
	storeOK(t, p.QueryRow(context.Background(), `select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::float8`).Scan(&n))
	return n
}

// PostgreSQL buffer reads/hits and temporary-file bytes, per fixture DB.
// These are database I/O counters, not host physical-disk measurements.
func benchIO(t *testing.T, p *pgxpool.Pool) map[string]int64 {
	t.Helper()
	var read, hit, temp, returned, fetched int64
	storeOK(t, p.QueryRow(context.Background(), `select blks_read,blks_hit,temp_bytes,tup_returned,tup_fetched from pg_stat_database where datname=current_database()`).Scan(&read, &hit, &temp, &returned, &fetched))
	return map[string]int64{"read_bytes": read * 8192, "buffer_hit_bytes": hit * 8192, "temp_bytes": temp, "tuples_returned": returned, "tuples_fetched": fetched}
}
func flushBenchStats(t *testing.T, p *pgxpool.Pool) {
	t.Helper()
	for _, c := range p.AcquireAllIdle(context.Background()) {
		_, err := c.Exec(context.Background(), `select pg_stat_force_next_flush()`)
		c.Release()
		storeOK(t, err)
	}
}
func ioDelta(after, before map[string]int64) map[string]int64 {
	for k, v := range after {
		after[k] = v - before[k]
	}
	return after
}

func benchSharedService(t *testing.T) *serviceFixture {
	t.Helper()
	ctx := context.Background()
	dsn := "postgres://postgres:fixture-source@" + testAddress("SOURCE", "18433") + "/source?sslmode=disable"
	admin, err := pgx.Connect(ctx, dsn)
	storeOK(t, err)
	name := fmt.Sprintf("webhooks_shared_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize())
	storeOK(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, "drop database "+pgx.Identifier{name}.Sanitize()+" with (force)")
		_ = admin.Close(ctx)
	})
	p, err := database.OpenService(ctx, strings.Replace(dsn, "/source?", "/"+name+"?", 1))
	storeOK(t, err)
	t.Cleanup(p.Close)
	storeOK(t, migrations.Run(ctx, p))
	f := &serviceFixture{ctx: ctx, pool: p, key: sha256.Sum256([]byte("public fixture encryption key"))}
	f.s, err = store.New(p, f.key)
	storeOK(t, err)
	return f
}
func heavyBody() (*cell.Cell, string) {
	nodes := make([]*cell.Cell, 2048)
	for i := range nodes {
		nodes[i] = cell.BeginCell().MustStoreUInt(uint64(i), 32).MustStoreSlice(make([]byte, 120), 960).EndCell()
	}
	for len(nodes) > 1 {
		next := make([]*cell.Cell, 0, (len(nodes)+3)/4)
		for i := 0; i < len(nodes); i += 4 {
			b := cell.BeginCell()
			for _, n := range nodes[i:min(i+4, len(nodes))] {
				b.MustStoreRef(n)
			}
			next = append(next, b.EndCell())
		}
		nodes = next
	}
	return nodes[0], base64.StdEncoding.EncodeToString(nodes[0].ToBOC())
}

// Opt-in, fixed workload for comparing two versions of the worker on identical
// profiles. Setup, connection warm-up and seed WAL are excluded.
// Published-to-HTTP latency includes lease claim and durable pending.
func TestWorkloadMeasurement(t *testing.T) {
	label := os.Getenv("WEBHOOKS_BENCHMARK_LABEL")
	if label == "" {
		t.Skip("set WEBHOOKS_BENCHMARK_LABEL for the opt-in workload")
	}
	profiles := []struct {
		name                    string
		subs, addresses         int
		kv, heavy, slow, shared bool
	}{
		{"overlap_pg", 32, 32, false, false, false, false},
		{"overlap_kv", 32, 32, true, false, false, false},
		{"million_sparse", 64, 1000000, false, false, false, false},
		{"heavy_payload", 16, 16, false, true, false, false},
		{"slow_endpoints", 32, 32, false, false, true, false},
		{"shared_wal", 32, 32, false, false, false, true},
		{"backfill_live", 24, 24, false, false, false, false},
	}
	for _, profile := range profiles {
		t.Run(profile.name, func(t *testing.T) {
			if only := os.Getenv("WEBHOOKS_BENCHMARK_PROFILE"); only != "" && only != profile.name {
				t.Skip("different profile")
			}
			var f *serviceFixture
			if profile.shared {
				f = benchSharedService(t)
			} else {
				f = newServiceFixture(t)
			}
			rf := newReaderFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
			defer cancel()
			f.ctx, rf.ctx = ctx, ctx
			if profile.heavy {
				c, boc := heavyBody()
				hash := base64.StdEncoding.EncodeToString(c.Hash())
				rf.exec(t, `insert into message_contents(hash,body) values($1::text::tonhash,$2::text::tonbytes)`, hash, boc)
				rf.exec(t, `insert into messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,body_hash) select hash,lt,mc_block_seqno,hash,'out',$1::text::tonhash from transactions`, hash)
			}
			kvURL := ""
			var kvBefore int64
			if profile.kv {
				rf.kv = kvClient(t, "KV", "18666")
				seedKV(t, rf.kv, 103)
				kvURL = "redis://" + testAddress("KV", "18666") + "/0"
			}
			// Each subscription receives three batches (blocks 100,101,103). Empty block
			// 102 is crossed under the same cursor guard. Sparse subscriptions have no matches.
			var measured atomic.Bool
			var published atomic.Int64
			var latMu sync.Mutex
			var latencies []float64
			var received, wire, backfillDelivered atomic.Int64
			handler := func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				wire.Add(int64(len(b)))
				if r.URL.Query().Get("slow") == "1" {
					select {
					case <-time.After(time.Second):
					case <-r.Context().Done():
					}
					w.WriteHeader(503)
					return
				}
				if r.URL.Query().Get("backfill") == "1" {
					backfillDelivered.Add(1)
					w.WriteHeader(204)
					return
				}
				if measured.Load() {
					latMu.Lock()
					latencies = append(latencies, float64(time.Now().UnixNano()-published.Load())/1e6)
					latMu.Unlock()
					received.Add(1)
				}
				w.WriteHeader(204)
			}
			url := realEndpoint(t, handler)
			slowURL := url
			separateOrigins := profile.slow && os.Getenv("WEBHOOKS_BENCHMARK_SEPARATE_ORIGINS") == "1"
			if separateOrigins {
				slowURL = realEndpoint(t, handler)
			}
			ids := make([]string, profile.subs)
			fast := profile.subs
			if profile.slow || profile.name == "backfill_live" {
				fast = 8
			}
			if profile.addresses > 10000 {
				fast = 4
			}
			for i := range ids {
				cmd := createCommand("bench", fmt.Sprint(i))
				cmd.Config.URL = url
				if profile.name == "backfill_live" {
					if i < fast {
						cmd.StartMCSeqno = 1097
					} else {
						cmd.Config.URL += "?backfill=1"
					}
				}
				if profile.slow && i >= fast {
					cmd.Config.URL = slowURL + "?slow=1"
				}
				if profile.addresses > 10000 && i >= fast {
					cmd.Addresses = nil
				}
				sub, err := f.s.CreatePaused(ctx, cmd)
				storeOK(t, err)
				ids[i] = sub.ID
			}
			if profile.addresses > 10000 {
				// 1,000,000 actual rows, rather than a mocked in-memory index. Filler
				// addresses differ across subscriptions and never match fixtureAccount.
				for i, id := range ids {
					n := profile.addresses / profile.subs
					if i < fast {
						n--
					}
					f.exec(t, `insert into subscription_addresses select $1::uuid,decode('00'||lpad(to_hex($2::bigint+n),64,'0'),'hex') from generate_series(1,$3::integer)n`, id, int64(i*20000), n)
				}
				f.exec(t, `update subscriptions s set address_count=(select count(*) from subscription_addresses a where a.subscription_id=s.id)`)
				if f.count(t, `select count(*) from subscription_addresses`) != 1000000 {
					t.Fatal("wrong address profile")
				}
			}
			if profile.name == "backfill_live" {
				rf.exec(t, `update transactions set mc_block_seqno=10000`)
				rf.exec(t, `insert into blocks(workchain,shard,seqno,mc_block_seqno) select -1,-9223372036854775808,n,n from generate_series(104,1099)n`)
				rf.exec(t, `insert into transactions select (jsonb_populate_record(null::transactions,to_jsonb(t)||jsonb_build_object('mc_block_seqno',n,'hash',encode(decode(md5('e7a'||n)||md5('e7b'||n),'hex'),'base64'),'lt',n*1000))).* from (select * from transactions limit 1)t cross join generate_series(100,1099)n`)
				rf.exec(t, `update _ton_indexer_progress set finalized_mc_seqno=1099`)
			}
			var publishedHead int32
			storeOK(t, rf.admin.QueryRow(ctx, `select finalized_mc_seqno from _ton_indexer_progress where id=1`).Scan(&publishedHead))
			rf.exec(t, `update _ton_indexer_progress set finalized_mc_seqno=99 where id=1`)
			sourceTrace, serviceTrace := &benchTrace{}, &benchTrace{}
			sourcePool := benchPool(t, rf.pool, sourceTrace)
			servicePool := benchPool(t, f.pool, serviceTrace)
			state, err := store.New(servicePool, f.key)
			storeOK(t, err)
			for _, id := range ids {
				_, err = f.s.Resume(ctx, store.SubscriptionRef{OwnerID: "bench", SubscriptionID: id})
				storeOK(t, err)
			}
			storeOK(t, sourcePool.Ping(ctx))
			storeOK(t, servicePool.Ping(ctx))
			sourceTrace.count.Store(0)
			serviceTrace.count.Store(0)
			// Optional indexer-like concurrent writes in another DB on the same PG18
			// instance: the service and writer genuinely share WAL and fsync resources.
			writerStop := make(chan struct{})
			writerDone := make(chan struct{})
			var writerBytes atomic.Int64
			if profile.shared {
				rf.exec(t, `create table bench_indexer_writes(id bigint generated always as identity,payload text)`)
				writer, err := pgx.Connect(ctx, rf.admin.Config().ConnString())
				storeOK(t, err)
				go func() {
					defer close(writerDone)
					defer writer.Close(context.Background())
					tick := time.NewTicker(10 * time.Millisecond)
					defer tick.Stop()
					for {
						select {
						case <-writerStop:
							return
						case <-tick.C:
							_, e := writer.Exec(ctx, `insert into bench_indexer_writes(payload) select repeat(md5(random()::text),32) from generate_series(1,100)`)
							if e != nil {
								return
							}
							writerBytes.Add(102400)
						}
					}
				}()
			} else {
				close(writerDone)
			}
			if profile.kv {
				info, e := rf.kv.Info(ctx, "stats").Result()
				storeOK(t, e)
				kvBefore = infoValue(info, "total_commands_processed")
			}
			_, err = rf.admin.Exec(ctx, `select pg_stat_force_next_flush()`)
			storeOK(t, err)
			_, err = f.pool.Exec(ctx, `select pg_stat_force_next_flush()`)
			storeOK(t, err)
			time.Sleep(time.Second)
			sourceBefore, serviceBefore := benchIO(t, rf.pool), benchIO(t, f.pool)
			walBefore := benchWAL(t, f.pool)
			runtime.GC()
			cpuBefore := cpuSeconds()
			// Make the prepared block range visible through finalized progress. The
			// clock starts immediately after that commit, before the worker starts.
			rf.exec(t, `update _ton_indexer_progress set finalized_mc_seqno=$1 where id=1`, publishedHead)
			start := time.Now()
			published.Store(start.UnixNano())
			measured.Store(true)
			var peakHeap, peakRSS atomic.Uint64
			sampleStop := make(chan struct{})
			sampleDone := make(chan struct{})
			go func() {
				defer close(sampleDone)
				tick := time.NewTicker(10 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-sampleStop:
						return
					case <-tick.C:
						var m runtime.MemStats
						runtime.ReadMemStats(&m)
						if m.HeapAlloc > peakHeap.Load() {
							peakHeap.Store(m.HeapAlloc)
						}
						rss := rssBytes()
						if rss > peakRSS.Load() {
							peakRSS.Store(rss)
						}
					}
				}
			}()
			completed := false
			stop := runWorker(t, &worker.Worker{Store: state, Reader: &source.TransactionsReader{Pool: sourcePool, Network: domain.Mainnet, KVPool: kvPool(t, kvURL)}, Sender: proxySender(t), Network: domain.Mainnet, ID: "measured", Enabled: func() bool { return true }})
			deadline := start.Add(180 * time.Second)
			for time.Now().Before(deadline) {
				if received.Load() >= int64(fast*3) {
					// For sparse routing, require the entire million-address scan to finish,
					// including persisted empty checkpoints, before measuring total work.
					var remaining int
					storeOK(t, f.pool.QueryRow(ctx, `select count(*) from subscriptions s join delivery_state d on d.subscription_id=s.id where s.id=any($1::uuid[]) and (d.cursor->>'mc_seqno')::integer<$2`, ids[:fast], func() int {
						if profile.name == "backfill_live" {
							return 1099
						}
						return 103
					}()).Scan(&remaining))
					if profile.addresses > 10000 {
						remaining = f.count(t, `select count(*) from delivery_state where (cursor->>'mc_seqno')::integer<103`)
					}
					if remaining == 0 && (!(profile.slow || profile.name == "backfill_live") || time.Since(start) >= func() time.Duration {
						if profile.slow {
							return 60 * time.Second
						}
						return 15 * time.Second
					}()) {
						completed = true
						break
					}
				}
				time.Sleep(25 * time.Millisecond)
			}
			stop()
			elapsed := time.Since(start)
			close(writerStop)
			<-writerDone
			close(sampleStop)
			<-sampleDone
			measured.Store(false)
			if !completed || received.Load() < int64(fast*3) {
				t.Fatalf("incomplete measured workload: %d/%d", received.Load(), fast*3)
			}
			kvCommands := int64(0)
			if profile.kv {
				info, e := rf.kv.Info(ctx, "stats").Result()
				storeOK(t, e)
				kvCommands = infoValue(info, "total_commands_processed") - kvBefore
			}
			var pendingBytes int64
			storeOK(t, f.pool.QueryRow(ctx, `select coalesce(sum(body_bytes),0) from pending_batches`).Scan(&pendingBytes))
			cpuUsed := cpuSeconds() - cpuBefore
			sourceQueries, serviceQueries := sourceTrace.count.Load(), serviceTrace.count.Load()
			flushBenchStats(t, sourcePool)
			flushBenchStats(t, servicePool)
			flushBenchStats(t, f.pool)
			// Let the idle sessions publish pg_stat counters; not part of the measured interval.
			time.Sleep(time.Second)
			sourceIO, serviceIO := ioDelta(benchIO(t, rf.pool), sourceBefore), ioDelta(benchIO(t, f.pool), serviceBefore)
			result := map[string]any{"label": label, "profile": profile.name, "published_head": publishedHead, "separate_origins": separateOrigins, "subscriptions": profile.subs, "addresses": profile.addresses, "seconds": elapsed.Seconds(), "delivered_batches": received.Load(), "http_bytes": wire.Load(), "backfill_batches": backfillDelivered.Load(), "source_queries": sourceQueries, "service_queries": serviceQueries, "kv_commands": kvCommands, "cpu_seconds": cpuUsed, "source_io": sourceIO, "service_io": serviceIO, "source_qps": float64(sourceQueries) / elapsed.Seconds(), "service_qps": float64(serviceQueries) / elapsed.Seconds(), "service_pool": servicePool.Config().MaxConns, "source_pool": sourcePool.Config().MaxConns, "peak_heap_bytes": peakHeap.Load(), "peak_rss_bytes": peakRSS.Load(), "pending_bytes": pendingBytes, "wal_bytes": benchWAL(t, f.pool) - walBefore, "indexer_write_bytes": writerBytes.Load(), "latency_ms": quantiles(latencies), "commit_ms": quantiles(serviceTrace.commits), "go": runtime.Version(), "cpus": runtime.NumCPU()}
			raw, _ := json.Marshal(result)
			t.Logf("WORKLOAD_MEASUREMENT %s", raw)
		})
	}
}
func infoValue(info, key string) int64 {
	for _, line := range strings.Split(info, "\n") {
		if strings.HasPrefix(line, key+":") {
			n, _ := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, key+":")), 10, 64)
			return n
		}
	}
	return 0
}
