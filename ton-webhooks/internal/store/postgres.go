package store

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

type Postgres struct {
	pool            *pgxpool.Pool
	cipher          cipher.AEAD
	maxPendingBytes int64
}

func New(pool *pgxpool.Pool, key [32]byte, maxPendingBytes ...int64) (*Postgres, error) {
	if pool == nil {
		return nil, ErrInvalid
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	s := &Postgres{pool: pool, cipher: aead}
	if len(maxPendingBytes) > 0 {
		if maxPendingBytes[0] < 0 {
			return nil, ErrInvalid
		}
		s.maxPendingBytes = maxPendingBytes[0]
	}
	return s, nil
}
func (s *Postgres) seal(raw []byte, scope string) ([]byte, error) {
	nonce := make([]byte, s.cipher.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return s.cipher.Seal(append([]byte{1}, nonce...), nonce, raw, []byte(scope)), nil
}
func (s *Postgres) open(raw []byte, scope string) ([]byte, error) {
	n := s.cipher.NonceSize()
	if len(raw) < 1+n || raw[0] != 1 {
		return nil, errors.New("invalid encrypted value")
	}
	b, err := s.cipher.Open(nil, raw[1:1+n], raw[1+n:], []byte(scope))
	if err != nil {
		return nil, errors.New("cannot decrypt stored value")
	}
	return b, nil
}
func newSecret() ([]byte, error)   { b := make([]byte, 32); _, err := rand.Read(b); return b, err }
func publicSecret(b []byte) string { return "whsec_" + base64.StdEncoding.EncodeToString(b) }

// CanonicalRequestHash expects already normalized API fields. UseNumber keeps
// integer inputs exact; marshaling sorts object keys without changing arrays.
func CanonicalRequestHash(raw []byte) ([32]byte, error) {
	canonical, err := canonicalJSON(raw)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(canonical), nil
}
func canonicalJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, ErrInvalid
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, ErrInvalid
	}
	return json.Marshal(v)
}

type diskCursor struct {
	Version   int              `json:"version"`
	Network   domain.Network   `json:"network"`
	EventType domain.EventType `json:"event_type"`
	MC        int32            `json:"mc_seqno"`
	Complete  bool             `json:"block_complete"`
	LT        uint64           `json:"lt,omitempty"`
	Hash      []byte           `json:"hash,omitempty"`
}

func encodeCursor(c domain.Cursor) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	d := diskCursor{Version: 1, Network: c.Network, EventType: c.EventType, MC: c.MCSeqno, Complete: c.BlockComplete, LT: c.LT}
	if !c.BlockComplete {
		d.Hash = c.Hash[:]
	}
	return json.Marshal(d)
}
func decodeCursor(raw []byte) (domain.Cursor, error) {
	var d diskCursor
	err := json.Unmarshal(raw, &d)
	c := domain.Cursor{Network: d.Network, EventType: d.EventType, MCSeqno: d.MC, BlockComplete: d.Complete, LT: d.LT}
	copy(c.Hash[:], d.Hash)
	if err != nil || d.Version != 1 || (!d.Complete && len(d.Hash) != 32) || (d.Complete && len(d.Hash) != 0) {
		return c, domain.ErrCursor
	}
	return c, c.Validate()
}
func addressBytes(address string) ([]byte, error) {
	parts := strings.Split(address, ":")
	if len(parts) != 2 || len(parts[1]) != 64 {
		return nil, ErrInvalid
	}
	var wc byte
	switch parts[0] {
	case "0":
	case "-1":
		wc = 255
	default:
		return nil, ErrInvalid
	}
	b, err := hex.DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalid
	}
	return append([]byte{wc}, b...), nil
}
func addressString(b []byte) string {
	wc := "0"
	if b[0] == 255 {
		wc = "-1"
	}
	return wc + ":" + strings.ToUpper(hex.EncodeToString(b[1:]))
}
func addresses(raw []string) ([][]byte, error) {
	out := make([][]byte, 0, len(raw))
	for _, a := range raw {
		b, err := addressBytes(a)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	slices.SortFunc(out, bytes.Compare)
	return slices.CompactFunc(out, bytes.Equal), nil
}
func validateConfig(c *SubscriptionConfig) error {
	if c.MaxEvents == 0 {
		c.MaxEvents = 500
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = 1048576
	}
	if len(c.Filters) == 0 {
		c.Filters = json.RawMessage(`{}`)
	}
	b, err := canonicalJSON(c.Filters)
	if err != nil || len(b) == 0 || b[0] != '{' || c.URL == "" || len(c.URL) > 2048 || utf8.RuneCountInString(c.Description) > MaxDescriptionLength || c.MaxEvents < 1 || c.MaxEvents > 500 || c.MaxBytes < 1024 || c.MaxBytes > 1048576 {
		return ErrInvalid
	}
	c.Filters = b
	return nil
}
func (s *Postgres) begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `set local synchronous_commit=on; set local lock_timeout='250ms'; set local statement_timeout='5s'`); err != nil {
		rollback(tx)
		return nil, err
	}
	return tx, nil
}

// Reset drops the pooled connections; those in use close when released. The
// worker calls it after a missed deadline, when the server behind them is
// likely gone, so that the next calls connect anew.
func (s *Postgres) Reset() { s.pool.Reset() }
func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}
func lockOwner(ctx context.Context, tx pgx.Tx, id string, create, exclusive bool) (bool, error) {
	if id == "" {
		return false, ErrInvalid
	}
	if create {
		if _, err := tx.Exec(ctx, "insert into owners(id) values($1) on conflict do nothing", id); err != nil {
			return false, err
		}
	}
	mode := "share"
	if exclusive {
		mode = "update"
	}
	var suspended bool
	err := tx.QueryRow(ctx, "select suspended from owners where id=$1 for "+mode, id).Scan(&suspended)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return suspended, err
}
func emit(ctx context.Context, tx pgx.Tx, owner, id, kind string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `insert into outbox(owner,subscription_id,kind,payload) values($1,nullif($2,'')::uuid,$3,$4)`, owner, id, kind, b)
	return err
}

// External preparation (client DNS, source bounds) runs before the transaction
// so that slow I/O never holds a service connection; a stored idempotent
// result is replayed without it. The transaction then takes the
// idempotency-key advisory lock, re-checks for a stored result, and locks
// owner -> subscription -> lease and re-reads all mutable state.
func command[T any](ctx context.Context, s *Postgres, owner, method, path string, idem Idempotency, create bool, status int, fn func(pgx.Tx, bool) (T, error), prepare func() error) (T, error) {
	var zero T
	scopeBytes, _ := json.Marshal([]string{owner, method, path, idem.Key})
	scope := "idempotency:" + string(scopeBytes)
	if prepare != nil {
		if idem.Key != "" {
			if out, found, err := replay[T](ctx, s, s.pool, owner, method, path, scope, idem); found || err != nil {
				return out, err
			}
		}
		if err := prepare(); err != nil {
			return zero, err
		}
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return zero, err
	}
	defer rollback(tx)
	if idem.Key != "" {
		if _, err = tx.Exec(ctx, "select pg_advisory_xact_lock(hashtextextended($1, 0))", scope); err != nil {
			return zero, err
		}
		out, found, err := replay[T](ctx, s, tx, owner, method, path, scope, idem)
		if err != nil {
			return zero, err
		}
		if found {
			return out, tx.Commit(ctx)
		}
	}
	suspended, err := lockOwner(ctx, tx, owner, create, true)
	if err != nil {
		return zero, err
	}
	result, err := fn(tx, suspended)
	// Retention expiry is a committed state transition even though resume fails.
	if err != nil {
		if errors.Is(err, ErrStartTooOld) {
			if e := tx.Commit(ctx); e != nil {
				return zero, e
			}
		}
		return result, err
	}
	if idem.Key != "" {
		raw, e := json.Marshal(result)
		if e != nil {
			return zero, e
		}
		encrypted, e := s.seal(raw, scope)
		if e != nil {
			return zero, e
		}
		_, err = tx.Exec(ctx, `insert into idempotency_keys(owner,method,path,key,request_hash,response_status,response_enc,expires_at) values($1,$2,$3,$4,$5,$6,$7,clock_timestamp()+interval '24 hours') on conflict(owner,method,path,key) do update set request_hash=excluded.request_hash,response_status=excluded.response_status,response_enc=excluded.response_enc,created_at=clock_timestamp(),expires_at=excluded.expires_at`, owner, method, path, idem.Key, idem.RequestHash[:], status, encrypted)
		if err != nil {
			return zero, err
		}
	}
	return result, tx.Commit(ctx)
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// replay returns the stored result of an idempotent command. found reports
// whether the key exists; a different request under the same key conflicts.
func replay[T any](ctx context.Context, s *Postgres, q queryRower, owner, method, path, scope string, idem Idempotency) (out T, found bool, err error) {
	var hash, encrypted []byte
	err = q.QueryRow(ctx, `select request_hash,response_enc from idempotency_keys where owner=$1 and method=$2 and path=$3 and key=$4 and expires_at>clock_timestamp()`, owner, method, path, idem.Key).Scan(&hash, &encrypted)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	if !bytes.Equal(hash, idem.RequestHash[:]) {
		return out, true, ErrConflict
	}
	raw, err := s.open(encrypted, scope)
	if err != nil {
		return out, true, err
	}
	return out, true, json.Unmarshal(raw, &out)
}

type row struct {
	Subscription
	secret      []byte
	leaseWorker *string
	leaseUntil  *time.Time
	token       int64
	now         time.Time
}

func readRow(ctx context.Context, tx pgx.Tx, id, owner string, lock bool) (*row, error) {
	if lock {
		// READ COMMITTED joins retain their statement snapshot while waiting for a
		// row lock. Lock the subscription alone, THEN read delivery_state in a new
		// statement, so an ACK/checkpoint committed during the wait is visible.
		var locked int
		err := tx.QueryRow(ctx, "select 1 from subscriptions where id=$1::uuid and owner=$2 for update", id, owner).Scan(&locked)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
	}
	r := &row{}
	var cursor []byte
	var reason, blocked *string
	query := `select s.id::text,s.owner,s.network,s.event_type,s.start_mc_seqno,s.config_version,s.url,s.description,s.filters,s.max_events,s.max_bytes,s.address_count,s.status::text,s.status_reason,o.suspended,d.cursor,d.blocked_reason,d.failing_since,d.last_success_at,s.secret_enc,s.created_at,s.updated_at,s.status_changed_at,d.last_error,d.last_retention_warning_at from subscriptions s join owners o on o.id=s.owner join delivery_state d on d.subscription_id=s.id where s.id=$1::uuid and s.owner=$2`
	err := tx.QueryRow(ctx, query, id, owner).Scan(&r.ID, &r.OwnerID, &r.Network, &r.EventType, &r.StartMCSeqno, &r.ConfigVersion, &r.Config.URL, &r.Config.Description, &r.Config.Filters, &r.Config.MaxEvents, &r.Config.MaxBytes, &r.AddressCount, &r.Status, &reason, &r.Suspended, &cursor, &blocked, &r.FailingSince, &r.LastSuccessAt, &r.secret, &r.CreatedAt, &r.UpdatedAt, &r.StatusChangedAt, &r.LastError, &r.LastRetentionWarningAt)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	r.Cursor, err = decodeCursor(cursor)
	if err != nil {
		return nil, err
	}
	if reason != nil {
		r.StatusReason = *reason
	}
	if blocked != nil {
		r.BlockedReason = *blocked
	}
	query = `select worker_id,lease_token,lease_until from leases where subscription_id=$1::uuid`
	if lock {
		query += " for update"
	}
	if err = tx.QueryRow(ctx, query, id).Scan(&r.leaseWorker, &r.token, &r.leaseUntil); err != nil {
		return nil, err
	}
	r.Lease.Guard = Guard{SubscriptionID: r.ID, ConfigVersion: r.ConfigVersion, ExpectedCursor: r.Cursor, LeaseToken: r.token}
	if r.leaseWorker != nil {
		r.Lease.Guard.WorkerID = *r.leaseWorker
	}
	if r.leaseUntil != nil {
		r.Lease.LeaseUntil = *r.leaseUntil
	}
	var p Pending
	var from, to []byte
	err = tx.QueryRow(ctx, `select webhook_id,from_cursor,to_cursor,event_count,body_bytes,attempt,next_attempt_at from pending_batches where subscription_id=$1::uuid`, id).Scan(&p.DeliveryID, &from, &to, &p.EventCount, &p.BodyBytes, &p.Attempt, &p.NextAttemptAt)
	if err == nil {
		p.CursorTo, err = decodeCursor(to)
		if err == nil {
			p.FromCursor, err = decodeCursor(from)
		}
		r.Pending = &p
	}
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	if err == nil {
		err = tx.QueryRow(ctx, "select clock_timestamp()").Scan(&r.now)
	}
	return r, err
}
func lockedRef(ctx context.Context, tx pgx.Tx, ref SubscriptionRef) (*row, error) {
	r, err := readRow(ctx, tx, ref.SubscriptionID, ref.OwnerID, true)
	if err == nil && ref.ExpectedConfigVersion != 0 && r.ConfigVersion != ref.ExpectedConfigVersion {
		return nil, ErrConflict
	}
	return r, err
}
func changed(ctx context.Context, tx pgx.Tx, r *row) (Change, error) {
	current, err := readRow(ctx, tx, r.ID, r.OwnerID, false)
	if err != nil {
		return Change{}, err
	}
	out := Change{Subscription: current.Subscription, EffectiveAfter: current.Cursor}
	if current.Pending != nil {
		out.EffectiveAfter = current.Pending.CursorTo
	}
	return out, nil
}
func statusChange(ctx context.Context, tx pgx.Tx, r *row, status, reason string) error {
	if r.Status == status && r.StatusReason == reason {
		return nil
	}
	if _, err := tx.Exec(ctx, `update subscriptions set status=$2::subscription_status,status_reason=nullif($3,''),status_changed_at=clock_timestamp(),updated_at=clock_timestamp() where id=$1::uuid`, r.ID, status, reason); err != nil {
		return err
	}
	r.Status, r.StatusReason = status, reason
	return emit(ctx, tx, r.OwnerID, r.ID, "status_changed", map[string]any{"status": status, "reason": reason})
}
func (s *Postgres) Get(ctx context.Context, owner, id string) (Subscription, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Subscription{}, err
	}
	defer rollback(tx)
	r, err := readRow(ctx, tx, id, owner, false)
	if err != nil {
		return Subscription{}, err
	}
	return r.Subscription, tx.Commit(ctx)
}
func (s *Postgres) workerRow(ctx context.Context, tx pgx.Tx, g Guard) (*row, error) {
	var owner string
	err := tx.QueryRow(ctx, "select owner from subscriptions where id=$1::uuid", g.SubscriptionID).Scan(&owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrStale
	}
	if err != nil {
		return nil, err
	}
	if _, err = lockOwner(ctx, tx, owner, false, false); err != nil {
		return nil, err
	}
	r, err := readRow(ctx, tx, g.SubscriptionID, owner, true)
	if errors.Is(err, ErrNotFound) {
		err = ErrStale
	}
	return r, err
}
func (r *row) held(g Guard) bool {
	return g.WorkerID != "" && r.leaseWorker != nil && *r.leaseWorker == g.WorkerID && r.token == g.LeaseToken && r.leaseUntil != nil && r.leaseUntil.After(r.now)
}
func (r *row) scanGuard(g Guard) error {
	if !r.held(g) || r.Status != "active" || r.Suspended || r.Pending != nil || r.ConfigVersion != g.ConfigVersion || r.Cursor != g.ExpectedCursor {
		return ErrStale
	}
	return nil
}
func forward(from, to domain.Cursor) error {
	cmp, err := domain.Compare(from, to)
	if err != nil {
		return err
	}
	if cmp >= 0 {
		return ErrInvalid
	}
	return nil
}
func durationSeconds(d time.Duration) float64 { return d.Seconds() }
func validTTL(d time.Duration) bool           { return d >= time.Second && d <= 5*time.Minute }
func subPath(id, suffix string) string        { return "/api/webhooks/v1/subscriptions/" + id + suffix }
