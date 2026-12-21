package rowdata

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

// Opt-in comparison on the fixed stage A mainnet replay. Include pgx conversion
// to the same strings required by HTTP.
func TestPgtonMainnet(t *testing.T) {
	dsn := os.Getenv("PGTON_MAINNET_DSN")
	if dsn == "" {
		t.Skip("set PGTON_MAINNET_DSN to the isolated mainnet replay")
	}
	ctx := context.Background()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	if err = RegisterTONTypes(ctx, db); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL jit=off; SET LOCAL max_parallel_workers_per_gather=0"); err != nil {
		t.Fatal(err)
	}
	var digest string
	if err = db.QueryRow(ctx, "SELECT md5(string_agg(root_hash::text,',' ORDER BY seqno)) FROM blocks WHERE workchain=-1").Scan(&digest); err != nil || digest != "747d5c0d702832544337582215076a5b" {
		t.Fatal("unexpected MC range", err)
	}

	for round := 0; round <= 4; round++ {
		for j := 0; j < 2; j++ {
			format := int16((round + j) % 2)
			for _, test := range []struct {
				name, query string
				count       int
			}{
				{"bodies", "SELECT hash,body FROM message_contents", 270698},
				{"accounts", "SELECT account,code_hash,data_hash FROM latest_account_states", 93755},
			} {
				start := time.Now()
				rows, err := db.Query(ctx, test.query, pgx.QueryResultFormats{format})
				if err != nil {
					t.Fatal(err)
				}
				n, size := 0, 0
				var hash models.HashType
				var boc models.BytesType
				var account models.AccountAddress
				var code, data *models.HashType
				for rows.Next() {
					for _, v := range rows.RawValues() {
						size += len(v)
					}
					if test.name == "bodies" {
						err = rows.Scan(&hash, &boc)
					} else {
						err = rows.Scan(&account, &code, &data)
					}
					if err != nil {
						t.Fatal(err)
					}
					n++
				}
				if rows.Err() != nil || n != test.count {
					t.Fatal(n, rows.Err())
				}
				t.Logf("%s round=%d format=%d fields=%d ms=%.3f", test.name, round, format, size, time.Since(start).Seconds()*1000)
			}
		}
	}
}
