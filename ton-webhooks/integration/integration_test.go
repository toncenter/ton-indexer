//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/migrations"
)

func port(name, fallback string) string {
	if value := os.Getenv("WEBHOOKS_TEST_" + name + "_PORT"); value != "" {
		return value
	}
	return fallback
}
func testAddress(name, fallback string) string {
	if os.Getenv("WEBHOOKS_TEST_CONTAINER") == "1" {
		return map[string]string{"SERVICE": "service-db:5432", "SOURCE": "source-db:5432", "KV": "kvrocks:6666", "KV2": "kvrocks-second:6666", "API": "api:8080", "API_METRICS": "api:8082", "WORKER_METRICS": "worker:8082", "WORKER": "worker:8080", "ENDPOINT": "endpoint:8080", "PROXY": "smokescreen:4750"}[name]
	}
	return "127.0.0.1:" + port(name, fallback)
}

func serviceDSN() string {
	return "postgres://postgres:fixture-service@" + testAddress("SERVICE", "18432") + "/webhooks?sslmode=disable"
}
func sourceDSN() string {
	return "postgres://webhook_reader:fixture-reader@" + testAddress("SOURCE", "18433") + "/source?sslmode=disable"
}

func TestPoolsAndSQLCursorOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	service, err := database.OpenService(ctx, serviceDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	source, err := database.OpenSource(ctx, sourceDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	var syncCommit string
	if err := service.QueryRow(ctx, "show synchronous_commit").Scan(&syncCommit); err != nil || syncCommit != "on" {
		t.Fatal(syncCommit, err)
	}
	if _, err := source.Exec(ctx, "delete from transactions where false"); err == nil {
		t.Fatal("source accepted a write")
	}
	// Check the database role as well, independently of the pool's session default.
	conn, err := source.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(ctx, "set default_transaction_read_only=off"); err != nil {
		t.Fatal(err)
	}
	_, writeErr := conn.Exec(ctx, "delete from transactions where false")
	_, resetErr := conn.Exec(ctx, "set default_transaction_read_only=on")
	conn.Release()
	if writeErr == nil || resetErr != nil {
		t.Fatal("read-only role was not enforced", resetErr)
	}
	rows, err := source.Query(ctx, `select t.mc_block_seqno, t.lt, t.hash::text from transactions t order by t.mc_block_seqno, t.lt, t.hash`)
	if err != nil {
		t.Fatal(err)
	}
	var ordered []domain.Cursor
	for rows.Next() {
		c := domain.Cursor{Network: domain.Mainnet, EventType: domain.Transactions}
		var lt int64
		var hash string
		if err := rows.Scan(&c.MCSeqno, &lt, &hash); err != nil {
			t.Fatal(err)
		}
		raw, err := base64.StdEncoding.DecodeString(hash)
		if err != nil || len(raw) != 32 {
			t.Fatal("bad pgton hash", err)
		}
		c.LT = uint64(lt)
		copy(c.Hash[:], raw)
		ordered = append(ordered, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(ordered) != 7 {
		t.Fatalf("fixture rows: %d", len(ordered))
	}
	shuffled := slices.Clone(ordered)
	slices.Reverse(shuffled)
	slices.SortFunc(shuffled, func(a, b domain.Cursor) int {
		n, err := domain.Compare(a, b)
		if err != nil {
			t.Fatal(err)
		}
		return n
	})
	if !slices.Equal(ordered, shuffled) {
		t.Fatal("Go ordering differs from SQL tonhash ordering")
	}
	for i, c := range ordered {
		// Exercise SQL keyset continuation at equal LT, with hash as tie-break.
		var count int
		err := source.QueryRow(ctx, `select count(*) from transactions where (mc_block_seqno,lt,hash)>($1,$2,$3::text::tonhash)`, c.MCSeqno, int64(c.LT), base64.StdEncoding.EncodeToString(c.Hash[:])).Scan(&count)
		if err != nil || count != len(ordered)-i-1 {
			t.Fatal("keyset mismatch", i, count, err)
		}
	}
	end := domain.Cursor{Network: domain.Mainnet, EventType: domain.Transactions, MCSeqno: 100, BlockComplete: true}
	var sqlCount int
	if err := source.QueryRow(ctx, "select count(*) from transactions where mc_block_seqno>$1", end.MCSeqno).Scan(&sqlCount); err != nil {
		t.Fatal(err)
	}
	goCount := 0
	for _, c := range ordered {
		n, _ := domain.Compare(c, end)
		if n > 0 {
			goCount++
		}
	}
	if goCount != sqlCount || goCount != 2 {
		t.Fatal("complete-block boundary mismatch")
	}
}

func TestMigrationsAtomicAndSerialized(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, serviceDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	name := fmt.Sprintf("webhooks_migration_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(ctx, "drop database "+pgx.Identifier{name}.Sanitize()+" with (force)") }()
	dsn := "postgres://postgres:fixture-service@" + testAddress("SERVICE", "18432") + "/" + name + "?sslmode=disable"
	pool, err := database.OpenService(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err = migrations.Apply(ctx, pool, fstest.MapFS{}); err != nil {
		t.Fatal(err)
	}
	files := fstest.MapFS{"0001_test.sql": {Data: []byte("create table test_migration (id int primary key); insert into test_migration values (1);")}}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); results <- migrations.Apply(ctx, pool, files) }()
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "select count(*) from test_migration").Scan(&count); err != nil || count != 1 {
		t.Fatal("migration was not applied exactly once", err)
	}
	files["0002_fail.sql"] = &fstest.MapFile{Data: []byte("create table must_rollback(id int); select 1/0;")}
	if err = migrations.Apply(ctx, pool, files); err == nil {
		t.Fatal("invalid migration succeeded")
	}
	var absent bool
	if err = pool.QueryRow(ctx, "select to_regclass('must_rollback') is null").Scan(&absent); err != nil || !absent {
		t.Fatal("DDL did not roll back", err)
	}
	delete(files, "0002_fail.sql")
	files["0001_test.sql"] = &fstest.MapFile{Data: []byte("select 42;")}
	if err = migrations.Apply(ctx, pool, files); err == nil {
		t.Fatal("accepted modified applied migration")
	}
	if err = migrations.Apply(ctx, pool, fstest.MapFS{}); err == nil {
		t.Fatal("accepted missing applied migration")
	}
	// Accidental indexer DSN must be refused before any webhook DDL.
	sourceAdmin, err := database.OpenService(ctx, "postgres://postgres:fixture-source@"+testAddress("SOURCE", "18433")+"/source?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer sourceAdmin.Close()
	if err = migrations.Run(ctx, sourceAdmin); err == nil {
		t.Fatal("migrated the indexer DB")
	}
	if err = sourceAdmin.QueryRow(ctx, "select to_regclass('webhook_schema_migrations') is null").Scan(&absent); err != nil || !absent {
		t.Fatal("indexer DB was modified", err)
	}
}

func TestRunningImagesAndEndpoint(t *testing.T) {
	client := &http.Client{Timeout: 6 * time.Second}
	for role, defaultPort := range map[string]string{"API": "18480", "WORKER": "18481"} {
		url := "http://" + testAddress(role, defaultPort) + "/readyz"
		deadline := time.Now().Add(15 * time.Second)
		for {
			res, err := client.Get(url)
			if err == nil {
				var status struct {
					Ready      bool
					Role       string
					Processing bool `json:"processing_implemented"`
					Delivery   bool `json:"delivery_enabled"`
				}
				decodeErr := json.NewDecoder(res.Body).Decode(&status)
				res.Body.Close()
				if res.StatusCode == 200 && decodeErr == nil && status.Ready && status.Role == strings.ToLower(role) && status.Processing && !status.Delivery {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s runtime did not become ready", role)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	kv := redis.NewClient(&redis.Options{Addr: testAddress("KV", "18666")})
	defer kv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const key = "ton-index:v1:progress:finalized_mc_seqno"
	if err := kv.Set(ctx, key, "103", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if value, err := kv.Get(ctx, key).Result(); err != nil || value != "103" {
		t.Fatal("Kvrocks fixture failed", err)
	}
	base := "http://" + testAddress("ENDPOINT", "18482")
	request, _ := http.NewRequest(http.MethodPut, base+"/control", bytes.NewBufferString(`{"status":413,"delay_ms":5}`))
	res, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 204 {
		t.Fatal(res.StatusCode)
	}
	body := []byte("{\"exact\":  \"bytes\"}\n")
	res, err = client.Post(base+"/webhook", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 413 {
		t.Fatal("control ignored", res.StatusCode)
	}
	res, err = client.Get(base + "/requests")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var recorded [][]byte
	if err := json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(&recorded); err != nil {
		t.Fatal(err)
	}
	if len(recorded) == 0 || !bytes.Equal(recorded[len(recorded)-1], body) {
		t.Fatal("endpoint changed request bytes")
	}
}
