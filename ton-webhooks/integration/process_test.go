//go:build integration

package integration

// These tests execute the actual API/worker binary in separate OS processes.
// SQL is used only to seed isolated fixtures and inject failures, never as the
// path under test for creating, pausing, resuming or acknowledging deliveries.
import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type serviceProcess struct {
	cmd         *exec.Cmd
	done        chan struct{}
	err         error
	base, admin string
	once        sync.Once
}

func procPort(t *testing.T) string {
	t.Helper()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	storeOK(t, e)
	p := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	storeOK(t, l.Close())
	return "127.0.0.1:" + p
}
func procWait(t *testing.T, label string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("e2e deadline: " + label)
}
func procContexts(t *testing.T, f *serviceFixture, rf *readerFixture) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	f.ctx = ctx
	rf.ctx = ctx
}
func procStart(t *testing.T, f *serviceFixture, rf *readerFixture, role string, overrides ...string) *serviceProcess {
	t.Helper()
	binary := os.Getenv("WEBHOOKS_E2E_BIN")
	if binary == "" {
		t.Skip("set WEBHOOKS_E2E_BIN to exercise real service processes")
	}
	listen, admin, metrics := procPort(t), procPort(t), procPort(t)
	cmd := exec.Command(binary, role)
	cmd.Env = append(os.Environ(),
		"WEBHOOKS_SERVICE_DSN="+f.pool.Config().ConnString(), "WEBHOOKS_SOURCE_DSN="+rf.pool.Config().ConnString(),
		"WEBHOOKS_STATE_DSN=", "WEBHOOKS_STATE_DSN_FILE=", "WEBHOOKS_NETWORK=mainnet",
		"WEBHOOKS_ENCRYPTION_KEY="+base64.StdEncoding.EncodeToString(f.key[:]), "WEBHOOKS_EGRESS_PROXY_URL=http://"+testAddress("PROXY", "18475"),
		"WEBHOOKS_DELIVERY_ENABLED=true", "WEBHOOKS_DEV_ALLOW_HTTP=true", "WEBHOOKS_DEV_ALLOW_PRIVATE=true",
		"WEBHOOKS_LISTEN="+listen, "WEBHOOKS_ADMIN_LISTEN="+admin, "WEBHOOKS_METRICS_LISTEN="+metrics)
	if rf.state != nil {
		cmd.Env = append(cmd.Env, "WEBHOOKS_STATE_DSN="+rf.state.pool.Config().ConnString())
	}
	cmd.Env = append(cmd.Env, overrides...)
	log, e := os.Create(filepath.Join(t.TempDir(), role+".log"))
	storeOK(t, e)
	cmd.Stdout = log
	cmd.Stderr = log
	p := &serviceProcess{cmd: cmd, done: make(chan struct{}), base: "http://" + listen, admin: "http://" + admin}
	storeOK(t, cmd.Start())
	go func() { p.err = cmd.Wait(); _ = log.Close(); close(p.done) }()
	t.Cleanup(func() { p.stop(t, false) })
	procWait(t, role+" readiness", func() bool {
		select {
		case <-p.done:
			t.Fatalf("%s exited before readiness (log %s)", role, log.Name())
		default:
		}
		c := http.Client{Timeout: time.Second}
		r, e := c.Get(p.base + "/readyz")
		if e != nil {
			return false
		}
		_ = r.Body.Close()
		return r.StatusCode == 200
	})
	return p
}
func (p *serviceProcess) stop(t *testing.T, hard bool) {
	t.Helper()
	p.once.Do(func() {
		select {
		case <-p.done:
			return
		default:
		}
		var err error
		if hard {
			err = p.cmd.Process.Kill()
		} else {
			err = p.cmd.Process.Signal(syscall.SIGTERM)
		}
		storeOK(t, err)
		select {
		case <-p.done:
			if !hard {
				storeOK(t, p.err)
			}
		case <-time.After(25 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
			t.Error("service did not stop")
		}
	})
}
func procHTTP(t *testing.T, base, method, path, owner string, body any, want int, key ...string) map[string]any {
	t.Helper()
	var b io.Reader
	if body != nil {
		raw, e := json.Marshal(body)
		storeOK(t, e)
		b = bytes.NewReader(raw)
	}
	req, e := http.NewRequest(method, base+path, b)
	storeOK(t, e)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", fmt.Sprintf("%d", time.Now().UnixNano()))
	if len(key) > 0 {
		req.Header.Set("Idempotency-Key", key[0])
	}
	if owner != "" {
		req.Header.Set("X-Owner-Id", owner)
		req.Header.Set("X-Max-Webhook-Subscriptions", "3")
		req.Header.Set("X-Max-Webhook-Addresses", "300")
	}
	c := http.Client{Timeout: 25 * time.Second}
	res, e := c.Do(req)
	storeOK(t, e)
	defer res.Body.Close()
	raw, e := io.ReadAll(res.Body)
	storeOK(t, e)
	if res.StatusCode != want {
		t.Fatalf("%s %s HTTP %d, expected %d", method, path, res.StatusCode, want)
	}
	out := map[string]any{}
	if len(raw) > 0 {
		storeOK(t, json.Unmarshal(raw, &out))
	}
	return out
}

func TestProcessesAPIRestartIdempotency(t *testing.T) {
	f, rf := newServiceFixture(t), newReaderFixture(t)
	procContexts(t, f, rf)
	var count atomic.Int32
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(200)
	})
	api := procStart(t, f, rf, "api")
	body := map[string]any{"url": url, "event_type": "transactions", "start_mc_seqno": "latest", "addresses": []string{string(fixtureAccount)}}
	first := procHTTP(t, api.base, "POST", "/api/webhooks/v1/subscriptions", "alice", body, 201, "create-fixed")
	id := first["subscription"].(map[string]any)["id"].(string)
	path := "/api/webhooks/v1/subscriptions/" + id + "/test"
	probe := procHTTP(t, api.base, "POST", path, "alice", nil, 200, "test-fixed")
	if count.Load() != 1 {
		t.Fatal("test delivery absent")
	}
	api.stop(t, false)
	rf.exec(t, "alter table _ton_indexer_progress rename to offline_progress")
	defer rf.exec(t, "alter table offline_progress rename to _ton_indexer_progress")
	api = procStart(t, f, rf, "api")
	again := procHTTP(t, api.base, "POST", "/api/webhooks/v1/subscriptions", "alice", body, 201, "create-fixed")
	a, _ := json.Marshal(first)
	b, _ := json.Marshal(again)
	if !bytes.Equal(a, b) {
		t.Fatal("create replay changed after process restart")
	}
	replayed := procHTTP(t, api.base, "POST", path, "alice", nil, 200, "test-fixed")
	a, _ = json.Marshal(probe)
	b, _ = json.Marshal(replayed)
	if !bytes.Equal(a, b) || count.Load() != 1 {
		t.Fatal("test replay repeated HTTP after process restart")
	}
	body["description"] = "different request"
	procHTTP(t, api.base, "POST", "/api/webhooks/v1/subscriptions", "alice", body, 409, "create-fixed")
	if f.count(t, "select count(*) from subscriptions") != 1 {
		t.Fatal("idempotency created extra subscription")
	}
}
func procCreate(t *testing.T, api *serviceProcess, url, kind string, addresses []string, start int32) (string, string) {
	out := procHTTP(t, api.base, "POST", "/api/webhooks/v1/subscriptions", "alice", map[string]any{"url": url, "event_type": kind, "start_mc_seqno": start, "addresses": addresses}, 201)
	s := out["subscription"].(map[string]any)
	return s["id"].(string), out["secret"].(string)
}
func procAction(t *testing.T, api *serviceProcess, id, action string) {
	procHTTP(t, api.base, "POST", "/api/webhooks/v1/subscriptions/"+id+"/"+action, "alice", nil, 200)
}
func procSigned(t *testing.T, r receivedDelivery, secret string) {
	t.Helper()
	key, e := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	storeOK(t, e)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(r.Header.Get("webhook-id") + "." + r.Header.Get("webhook-timestamp") + "."))
	_, _ = mac.Write(r.Body)
	got, e := base64.StdEncoding.DecodeString(strings.TrimPrefix(r.Header.Get("webhook-signature"), "v1,"))
	storeOK(t, e)
	if !hmac.Equal(got, mac.Sum(nil)) {
		t.Fatal("invalid process delivery signature")
	}
}
func procReceived(t *testing.T, ch <-chan receivedDelivery) receivedDelivery {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(25 * time.Second):
		t.Fatal("no process delivery")
		return receivedDelivery{}
	}
}
func procAssertPendingCleared(t *testing.T, f *serviceFixture, id string) {
	procWait(t, "ACK persisted", func() bool {
		return f.count(t, "select count(*) from pending_batches where subscription_id=$1::uuid", id) == 0
	})
}

func TestProcessesCrashRetryAndGracefulShutdown(t *testing.T) {
	for _, hard := range []bool{true, false} {
		t.Run(fmt.Sprintf("SIGKILL=%v", hard), func(t *testing.T) {
			f, rf := newServiceFixture(t), newReaderFixture(t)
			procContexts(t, f, rf)
			calls := make(chan receivedDelivery, 20)
			gate := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(gate) }) }
			t.Cleanup(release)
			url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				calls <- receivedDelivery{b, r.Header.Clone()}
				<-gate
				w.WriteHeader(200)
			})
			api := procStart(t, f, rf, "api")
			id, secret := procCreate(t, api, url, "transactions", []string{string(fixtureAccount)}, 100)
			procAction(t, api, id, "resume")
			w1 := procStart(t, f, rf, "worker")
			first := procReceived(t, calls)
			procSigned(t, first, secret)
			if hard {
				w1.stop(t, true)
				// Simulate expiration of the abandoned worker lease/attempt, without waiting 30s.
				f.exec(t, "update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid", id)
				f.exec(t, "update delivery_log set reserved_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid and completed_at is null", id)
				_ = procStart(t, f, rf, "worker")
				second := procReceived(t, calls)
				procSigned(t, second, secret)
				if !bytes.Equal(first.Body, second.Body) || first.Header.Get("webhook-id") != second.Header.Get("webhook-id") {
					t.Fatal("crash changed persisted pending")
				}
				procAction(t, api, id, "pause")
				release()
				procAssertPendingCleared(t, f, id)
				if f.count(t, "select count(*) from delivery_log where subscription_id=$1::uuid and result='succeeded' and applied_to_state", id) != 1 {
					t.Fatal("expected one durable ACK")
				}
			} else {
				procAction(t, api, id, "pause")
				storeOK(t, w1.cmd.Process.Signal(syscall.SIGTERM))
				time.Sleep(150 * time.Millisecond)
				select {
				case <-w1.done:
					t.Fatal("worker exited before in-flight delivery completed")
				default:
				}
				release()
				select {
				case <-w1.done:
					storeOK(t, w1.err)
				case <-time.After(20 * time.Second):
					t.Fatal("graceful shutdown did not finish")
				}
				procAssertPendingCleared(t, f, id)
			}
		})
	}
}

func TestProcessesDelayedJettonReceiver(t *testing.T) {
	for _, delay := range []int32{1, 3} {
		t.Run(fmt.Sprintf("N+%d", delay), func(t *testing.T) {
			f := newServiceFixture(t)
			rf, c, _, _ := fullJetton(t, "standalone")
			procContexts(t, f, rf)
			const n int32 = 100
			rf.exec(t, "update messages set mc_seqno=$1 where tx_hash=$2::text::tonhash", n, string(c.Sender.Hash))
			rf.exec(t, "update jetton_transfers set mc_seqno=$1", n)
			rf.exec(t, "update transactions set mc_block_seqno=$1 where hash=$2::text::tonhash", n, string(c.Sender.Hash))
			rf.exec(t, "delete from messages where tx_hash=$1::text::tonhash", string(c.Receiver.Hash))
			rf.exec(t, "delete from transactions where hash=$1::text::tonhash", string(c.Receiver.Hash))
			rf.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=100")
			calls := make(chan receivedDelivery, 20)
			url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				calls <- receivedDelivery{b, r.Header.Clone()}
				w.WriteHeader(200)
			})
			api := procStart(t, f, rf, "api")
			id, secret := procCreate(t, api, url, "jetton_transfers", []string{string(c.Transfer.Source)}, n)
			procAction(t, api, id, "resume")
			w1 := procStart(t, f, rf, "worker")
			time.Sleep(time.Second)
			select {
			case <-calls:
				t.Fatal("sender emitted credit before receiver")
			default:
			}
			w1.stop(t, false)
			rf.exec(t, "insert into transactions select * from json_populate_record(null::transactions,$1::json)", string(c.Row["receiver"]))
			var messages []json.RawMessage
			storeOK(t, json.Unmarshal(c.Row["receiver_messages"], &messages))
			for _, m := range messages {
				rf.exec(t, "insert into messages select * from json_populate_record(null::messages,$1::json)", string(m))
			}
			rf.exec(t, "update transactions set mc_block_seqno=$1 where hash=$2::text::tonhash", n+delay, string(c.Receiver.Hash))
			rf.exec(t, "update messages set mc_seqno=$1 where tx_hash=$2::text::tonhash", n+delay, string(c.Receiver.Hash))
			_ = procStart(t, f, rf, "worker")
			time.Sleep(time.Second)
			select {
			case <-calls:
				t.Fatal("receiver above ready head delivered")
			default:
			}
			rf.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=$1", n+delay)
			received := procReceived(t, calls)
			procSigned(t, received, secret)
			var batch struct {
				Data struct {
					Events []struct {
						ID     string `json:"id"`
						MC     int32  `json:"mc_seqno"`
						Sender struct {
							MC int32 `json:"mc_block_seqno"`
						} `json:"sender_transaction"`
					} `json:"events"`
				} `json:"data"`
			}
			storeOK(t, json.Unmarshal(received.Body, &batch))
			if len(batch.Data.Events) != 1 || batch.Data.Events[0].MC != n+delay || batch.Data.Events[0].Sender.MC != n || batch.Data.Events[0].ID != "jetton_transfer:mainnet:"+string(c.Receiver.Hash) {
				t.Fatal("wrong delayed credit")
			}
			procAction(t, api, id, "pause")
			procAssertPendingCleared(t, f, id)
		})
	}
}

func TestProcessesSourceOutageAndOutboxReplay(t *testing.T) {
	f, rf := newServiceFixture(t), newReaderFixture(t)
	procContexts(t, f, rf)
	var status atomic.Int32
	status.Store(500)
	calls := make(chan receivedDelivery, 64)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		calls <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(int(status.Load()))
	})
	api := procStart(t, f, rf, "api")
	id, _ := procCreate(t, api, url, "transactions", []string{string(fixtureAccount)}, 100)
	procAction(t, api, id, "resume")
	_ = procStart(t, f, rf, "worker")
	first := procReceived(t, calls)
	db := pgx.Identifier{rf.pool.Config().ConnConfig.Database}.Sanitize()
	// Disable connections to this fixture database only. The administrative
	// session stays open so recovery is guaranteed even if an assertion fails.
	cfg := rf.admin.Config().Copy()
	cfg.Database = "postgres"
	control, err := pgx.ConnectConfig(f.ctx, cfg)
	storeOK(t, err)
	defer control.Close(context.Background())
	_, err = control.Exec(f.ctx, "alter database "+db+" allow_connections false")
	storeOK(t, err)
	defer func() {
		_, err := control.Exec(context.Background(), "alter database "+db+" allow_connections true")
		storeOK(t, err)
	}()
	_, err = control.Exec(f.ctx, "select pg_terminate_backend(pid) from pg_stat_activity where datname=$1 and usename='webhook_reader'", rf.pool.Config().ConnConfig.Database)
	storeOK(t, err)
	status.Store(200)
	second := procReceived(t, calls)
	if first.Header.Get("webhook-id") != second.Header.Get("webhook-id") || !bytes.Equal(first.Body, second.Body) {
		t.Fatal("source outage rewrote saved pending")
	}
	procWait(t, "source_blocked control event", func() bool {
		return f.count(t, "select count(*) from outbox where subscription_id=$1::uuid and kind='source_blocked'", id) > 0
	})
	_, err = control.Exec(f.ctx, "alter database "+db+" allow_connections true")
	storeOK(t, err)
	procWait(t, "source_ready control event", func() bool {
		return f.count(t, "select count(*) from outbox where subscription_id=$1::uuid and kind='source_ready'", id) > 0
	})
	procAction(t, api, id, "pause")
	// A consumer crash after delivery but before ACK must yield the same events
	// with a new claim token. No max-ID cursor is involved.
	claim := procHTTP(t, api.admin, "POST", "/admin/v1/outbox/claim", "", map[string]any{"limit": 64}, 200)
	before := map[string]string{}
	for _, item := range claim["events"].([]any) {
		e := item.(map[string]any)
		before[e["id"].(string)] = e["claim_token"].(string)
	}
	if len(before) == 0 {
		t.Fatal("no control events")
	}
	f.exec(t, "update outbox set claim_until=clock_timestamp()-interval '1 second' where acked_at is null")
	claim = procHTTP(t, api.admin, "POST", "/admin/v1/outbox/claim", "", map[string]any{"limit": 64}, 200)
	var stale, valid []map[string]string
	for _, item := range claim["events"].([]any) {
		e := item.(map[string]any)
		id, token := e["id"].(string), e["claim_token"].(string)
		if old, ok := before[id]; ok {
			if old == token {
				t.Fatal("claim token reused")
			}
			stale = append(stale, map[string]string{"id": id, "claim_token": old})
			valid = append(valid, map[string]string{"id": id, "claim_token": token})
		}
	}
	if len(valid) != len(before) {
		t.Fatal("control event lost after claim expiry")
	}
	out := procHTTP(t, api.admin, "POST", "/admin/v1/outbox/ack", "", map[string]any{"events": stale}, 200)
	if len(out["acked"].([]any)) != 0 {
		t.Fatal("stale ACK accepted")
	}
	for range 2 {
		out = procHTTP(t, api.admin, "POST", "/admin/v1/outbox/ack", "", map[string]any{"events": valid}, 200)
		if len(out["acked"].([]any)) != len(valid) {
			t.Fatal("ACK/repeated ACK not idempotent")
		}
	}
}

func TestProcessesFailureThresholdRetentionAndSuspend(t *testing.T) {
	f, rf := newServiceFixture(t), newReaderFixture(t)
	rf.useHot(t)
	procContexts(t, f, rf)
	calls := make(chan receivedDelivery, 64)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		calls <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(500)
	})
	api := procStart(t, f, rf, "api")
	id, _ := procCreate(t, api, url, "transactions", []string{string(fixtureAccount)}, 100)
	procAction(t, api, id, "resume")
	w := procStart(t, f, rf, "worker")
	_ = procReceived(t, calls)
	procWait(t, "first failure persisted", func() bool {
		return f.count(t, "select count(*) from pending_batches where subscription_id=$1::uuid and consecutive_failures>=1", id) == 1
	})
	// Prepare the elapsed time/previous failures, then require a NEW genuine HTTP
	// failure from the real process to trigger endpoint_failing.
	f.exec(t, "update delivery_state set failing_since=clock_timestamp()-interval '25 hours' where subscription_id=$1::uuid", id)
	f.exec(t, "update pending_batches set consecutive_failures=19,next_attempt_at=clock_timestamp() where subscription_id=$1::uuid", id)
	procWait(t, "24h/20 failures automatic pause", func() bool {
		return f.count(t, "select count(*) from subscriptions where id=$1::uuid and status='paused' and status_reason='endpoint_failing'", id) == 1
	})
	w.stop(t, false)
	// Resume clears the failure streak but does not erase pending bytes/ID.
	var before []byte
	storeOK(t, f.pool.QueryRow(f.ctx, "select body from pending_batches where subscription_id=$1::uuid", id).Scan(&before))
	procAction(t, api, id, "resume")
	procAction(t, api, id, "pause")
	var after []byte
	storeOK(t, f.pool.QueryRow(f.ctx, "select body from pending_batches where subscription_id=$1::uuid", id).Scan(&after))
	if !bytes.Equal(before, after) {
		t.Fatal("resume changed pending")
	}
	procHTTP(t, api.admin, "POST", "/admin/v1/owners/alice/suspend", "", nil, 200)
	procHTTP(t, api.base, "POST", "/api/webhooks/v1/subscriptions/"+id+"/test", "alice", nil, 403)
	inherited, _ := procCreate(t, api, url, "transactions", []string{string(fixtureAccount)}, 100)
	resource := procHTTP(t, api.base, "GET", "/api/webhooks/v1/subscriptions/"+inherited, "alice", nil, 200)
	if resource["suspended"] != true {
		t.Fatal("new subscription did not inherit suspension")
	}
	procHTTP(t, api.admin, "POST", "/admin/v1/owners/alice/unsuspend", "", nil, 200)
	rf.exec(t, "update _ton_hot_cold_split set seqno=103")
	_ = procStart(t, f, rf, "worker")
	procWait(t, "paused subscription expires past hot", func() bool {
		return f.count(t, "select count(*) from subscriptions where id=$1::uuid and status='expired' and status_reason='history_unavailable'", inherited) == 1
	})
	procHTTP(t, api.base, "POST", "/api/webhooks/v1/subscriptions/"+inherited+"/resume", "alice", nil, 409)
	if f.count(t, "select count(*) from pending_batches where subscription_id=$1::uuid", id) != 1 {
		t.Fatal("retention discarded persisted pending")
	}
}

func TestProcessesURLABARejectsLateWorker(t *testing.T) {
	f, rf := newServiceFixture(t), newReaderFixture(t)
	procContexts(t, f, rf)
	calls, gate := make(chan receivedDelivery, 20), make(chan struct{})
	var once sync.Once
	var count atomic.Int32
	release := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		calls <- receivedDelivery{b, r.Header.Clone()}
		if count.Add(1) == 1 {
			<-gate
		}
		w.WriteHeader(200)
	})
	var unexpected atomic.Int32
	urlB := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) { unexpected.Add(1); w.WriteHeader(200) })
	api := procStart(t, f, rf, "api")
	id, _ := procCreate(t, api, url, "transactions", []string{string(fixtureAccount)}, 100)
	procAction(t, api, id, "resume")
	_ = procStart(t, f, rf, "worker")
	old := procReceived(t, calls)
	procAction(t, api, id, "pause")
	for _, target := range []string{urlB, url} {
		procHTTP(t, api.base, "PATCH", "/api/webhooks/v1/subscriptions/"+id, "alice", map[string]any{"url": target}, 200)
	}
	procAction(t, api, id, "resume")
	_ = procStart(t, f, rf, "worker")
	current := procReceived(t, calls)
	if old.Header.Get("webhook-id") != current.Header.Get("webhook-id") || !bytes.Equal(old.Body, current.Body) {
		t.Fatal("URL change rebuilt pending")
	}
	procAction(t, api, id, "pause")
	procAssertPendingCleared(t, f, id)
	release()
	procWait(t, "late worker result recorded as stale", func() bool {
		return f.count(t, "select count(*) from delivery_log where subscription_id=$1::uuid and completed_at is not null and not applied_to_state", id) > 0
	})
	if f.count(t, "select count(*) from delivery_log where subscription_id=$1::uuid and result='succeeded' and applied_to_state", id) != 1 || unexpected.Load() != 0 {
		t.Fatal("stale worker affected acknowledged state")
	}
}

func TestProcessesCrashAfterEndpointAcceptanceBeforeACK(t *testing.T) {
	f, rf := newServiceFixture(t), newReaderFixture(t)
	procContexts(t, f, rf)
	calls, locked := make(chan receivedDelivery, 20), make(chan pgx.Tx, 1)
	var count atomic.Int32
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if count.Add(1) == 1 {
			tx, err := f.pool.Begin(f.ctx)
			if err != nil {
				w.WriteHeader(500)
				return
			}
			if _, err = tx.Exec(f.ctx, "select id from owners where id='alice' for update"); err != nil {
				_ = tx.Rollback(context.Background())
				w.WriteHeader(500)
				return
			}
			locked <- tx
		}
		calls <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(200)
	})
	api := procStart(t, f, rf, "api")
	id, _ := procCreate(t, api, url, "transactions", []string{string(fixtureAccount)}, 100)
	procAction(t, api, id, "resume")
	firstWorker := procStart(t, f, rf, "worker")
	first := procReceived(t, calls)
	var blocker pgx.Tx
	select {
	case blocker = <-locked:
	case <-time.After(time.Second):
		t.Fatal("ACK blocker absent")
	}
	defer blocker.Rollback(context.Background())
	time.Sleep(150 * time.Millisecond)
	firstWorker.stop(t, true)
	storeOK(t, blocker.Rollback(context.Background()))
	if f.count(t, "select count(*) from pending_batches where subscription_id=$1::uuid", id) != 1 {
		t.Fatal("pending lost before ACK")
	}
	f.exec(t, "update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid", id)
	f.exec(t, "update delivery_log set reserved_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid and completed_at is null", id)
	_ = procStart(t, f, rf, "worker")
	second := procReceived(t, calls)
	if first.Header.Get("webhook-id") != second.Header.Get("webhook-id") || !bytes.Equal(first.Body, second.Body) {
		t.Fatal("ambiguous ACK retry changed identity")
	}
	procAction(t, api, id, "pause")
	procAssertPendingCleared(t, f, id)
	if f.count(t, "select count(*) from delivery_log where subscription_id=$1::uuid and result='succeeded' and applied_to_state", id) != 1 {
		t.Fatal("double ACK")
	}
}

// A local network partition proxy closes existing sockets and rejects new ones.
type statePartition struct {
	listener    net.Listener
	mu          sync.Mutex
	down        bool
	connections map[net.Conn]bool
}

func newStatePartition(t *testing.T) *statePartition {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	storeOK(t, err)
	p := &statePartition{listener: l, connections: map[net.Conn]bool{}}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.down {
				p.mu.Unlock()
				_ = c.Close()
				continue
			}
			p.connections[c] = true
			p.mu.Unlock()
			go func() {
				defer func() { p.mu.Lock(); delete(p.connections, c); p.mu.Unlock(); _ = c.Close() }()
				up, err := net.Dial("tcp", testAddress("SOURCE", "18433"))
				if err != nil {
					return
				}
				defer up.Close()
				go func() { _, _ = io.Copy(up, c); _ = up.Close() }()
				_, _ = io.Copy(c, up)
			}()
		}
	}()
	t.Cleanup(func() { p.setDown(true); _ = l.Close() })
	return p
}
func (p *statePartition) setDown(value bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = value
	if value {
		for c := range p.connections {
			_ = c.Close()
		}
	}
}

func TestProcessesStatePartitionAndMissingPayload(t *testing.T) {
	f := newServiceFixture(t)
	rf, c, _, _ := fullJetton(t, "hot")
	procContexts(t, f, rf)
	var body string
	storeOK(t, rf.admin.QueryRow(f.ctx, `DELETE FROM message_contents_hot
		WHERE mc_seqno=$1 AND hash=$2::text::tonhash RETURNING body::text`, c.Receiver.MC, string(c.Incoming.Body)).Scan(&body))
	p := newStatePartition(t)
	stateEnv := "WEBHOOKS_STATE_DSN=" + strings.Replace(rf.state.pool.Config().ConnString(),
		testAddress("SOURCE", "18433"), p.listener.Addr().String(), 1)
	calls := make(chan receivedDelivery, 20)
	var status atomic.Int32
	status.Store(500)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		calls <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(int(status.Load()))
	})
	api := procStart(t, f, rf, "api", stateEnv)
	id, _ := procCreate(t, api, url, "jetton_transfers", []string{string(c.Transfer.Destination)}, c.Receiver.MC)
	procAction(t, api, id, "resume")
	_ = procStart(t, f, rf, "worker", stateEnv)
	procWait(t, "missing raw body blocks source", func() bool {
		return f.count(t, "select count(*) from delivery_state where subscription_id=$1::uuid and blocked_reason='source_not_ready'", id) == 1
	})
	select {
	case <-calls:
		t.Fatal("sent incomplete jetton payload")
	default:
	}
	if f.count(t, "select count(*) from pending_batches where subscription_id=$1::uuid", id) != 0 {
		t.Fatal("saved incomplete event")
	}
	rf.exec(t, "insert into message_contents_hot values($1,$2::text::tonhash,$3::text::tonbytes)", c.Receiver.MC, string(c.Incoming.Body), body)
	first := procReceived(t, calls)
	procWait(t, "500 persisted", func() bool {
		return f.count(t, "select count(*) from pending_batches where subscription_id=$1::uuid and consecutive_failures>=1", id) == 1
	})
	blockedBefore := f.count(t, "select count(*) from outbox where subscription_id=$1::uuid and kind='source_blocked'", id)
	readyBefore := f.count(t, "select count(*) from outbox where subscription_id=$1::uuid and kind='source_ready'", id)
	p.setDown(true)
	status.Store(200)
	second := procReceived(t, calls)
	if !bytes.Equal(first.Body, second.Body) || first.Header.Get("webhook-id") != second.Header.Get("webhook-id") {
		t.Fatal("State outage changed pending")
	}
	procAssertPendingCleared(t, f, id)
	procWait(t, "State partition produces a NEW source_blocked", func() bool {
		return f.count(t, "select count(*) from outbox where subscription_id=$1::uuid and kind='source_blocked'", id) > blockedBefore
	})
	p.setDown(false)
	procWait(t, "source recovered on a fresh state snapshot", func() bool {
		return f.count(t, "select count(*) from outbox where subscription_id=$1::uuid and kind='source_ready'", id) > readyBefore
	})
	procAction(t, api, id, "pause")
}

func TestProcessesConcurrentOwnerQuota(t *testing.T) {
	f, rf := newServiceFixture(t), newReaderFixture(t)
	procContexts(t, f, rf)
	api := procStart(t, f, rf, "api")
	addresses := make([]string, 100)
	for n := range addresses {
		addresses[n] = fmt.Sprintf("0:%064x", n)
	}
	const attempts = 8
	statuses := make(chan int, attempts)
	var wg sync.WaitGroup
	for n := range attempts {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			body, _ := json.Marshal(map[string]any{"url": "https://example.com/hook", "event_type": "transactions", "start_mc_seqno": 100, "addresses": addresses, "description": fmt.Sprint(n)})
			req, err := http.NewRequest("POST", api.base+"/api/webhooks/v1/subscriptions", bytes.NewReader(body))
			if err != nil {
				statuses <- 0
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Owner-Id", "alice")
			req.Header.Set("X-Max-Webhook-Subscriptions", "3")
			req.Header.Set("X-Max-Webhook-Addresses", "300")
			req.Header.Set("Idempotency-Key", fmt.Sprint(n))
			client := http.Client{Timeout: 20 * time.Second}
			r, err := client.Do(req)
			if err != nil {
				statuses <- 0
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			statuses <- r.StatusCode
		}(n)
	}
	wg.Wait()
	close(statuses)
	accepted, rejected := 0, 0
	for status := range statuses {
		switch status {
		case 201:
			accepted++
		case 422:
			rejected++
		default:
			t.Fatalf("unexpected concurrent create HTTP %d", status)
		}
	}
	if accepted != 3 || rejected != 5 {
		t.Fatal("concurrent owner quota exceeded", accepted, rejected)
	}
	listed := procHTTP(t, api.base, "GET", "/api/webhooks/v1/subscriptions", "alice", nil, 200)["subscriptions"].([]any)
	total := 0
	for _, s := range listed {
		total += int(s.(map[string]any)["address_count"].(float64))
	}
	if len(listed) != 3 || total != 300 {
		t.Fatal("wrong committed owner totals")
	}
}
