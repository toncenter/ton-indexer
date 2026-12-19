// import-address-metadata copies only the off-chain address cache from a
// stopped v1.3 installation. It does not migrate the indexer's database.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/toncenter/ton-indexer/ton-index-go/internal/bootstrap"
)

const (
	batchSize = 1000
	prefix    = "ton-index:v1:address_metadata:"
)

type writeBatch func([]json.RawMessage) error

func readPostgres(ctx context.Context, dsn string, write writeBatch) error {
	conn, err := bootstrap.Open(ctx, dsn, true)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, "SELECT to_jsonb(m) FROM address_metadata m")
	if err != nil {
		return err
	}
	defer rows.Close()
	batch := make([]json.RawMessage, 0, batchSize)
	for rows.Next() {
		var row []byte
		if err := rows.Scan(&row); err != nil {
			return err
		}
		batch = append(batch, row)
		if len(batch) == batchSize {
			if err := write(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(batch) > 0 {
		return write(batch)
	}
	return nil
}

func readKvrocks(ctx context.Context, addr string, db int, write writeBatch) error {
	client := redis.NewClient(&redis.Options{
		Addr: addr, DB: db, Username: os.Getenv("KVROCKS_USER"), Password: os.Getenv("KVROCKS_PASSWORD"),
	})
	defer client.Close()
	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, prefix+"*:payload", batchSize).Result()
		if err != nil {
			return err
		}
		for chunk := range slices.Chunk(keys, batchSize) {
			fields := make([]string, 0, 3*len(chunk))
			for _, key := range chunk {
				base := strings.TrimSuffix(key, "payload")
				fields = append(fields, key, base+"is_nsfw", base+"is_scam")
			}
			values, err := client.MGet(ctx, fields...).Result()
			if err != nil {
				return err
			}
			batch := make([]json.RawMessage, len(chunk))
			for i, key := range chunk {
				batch[i], err = kvMetadata(key, values[3*i:3*i+3])
				if err != nil {
					return err
				}
			}
			if err := write(batch); err != nil {
				return err
			}
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}

func kvMetadata(key string, fields []any) (json.RawMessage, error) {
	data, ok := fields[0].(string)
	var id struct{ Address, Type string }
	if !ok || json.Unmarshal([]byte(data), &id) != nil || id.Address == "" || id.Type == "" ||
		key != prefix+id.Address+":"+id.Type+":payload" {
		return nil, fmt.Errorf("missing or inconsistent metadata for key %q", key)
	}
	if fields[1] == nil && fields[2] == nil {
		return json.RawMessage(data), nil
	}
	var row map[string]json.RawMessage
	if err := json.Unmarshal([]byte(data), &row); err != nil {
		return nil, err
	}
	for i, flag := range []string{"is_nsfw", "is_scam"} {
		if fields[i+1] == nil {
			continue
		}
		b, err := strconv.ParseBool(fmt.Sprint(fields[i+1]))
		if err != nil {
			return nil, fmt.Errorf("%s for %q: %w", flag, key, err)
		}
		row[flag] = json.RawMessage(strconv.FormatBool(b))
	}
	return json.Marshal(row)
}

// SCAN can return a key more than once. Keep JSON values intact, including
// arbitrary-precision numbers in extra and nullable fields of older tables.
const upsert = `
    INSERT INTO address_metadata AS dst
        (address,type,valid,name,description,extra,symbol,image,updated_at,expires_at,reindex_allowed,is_nsfw,is_scam)
    SELECT DISTINCT ON (address,type)
        address,type,valid,name,description,extra,symbol,image,updated_at,expires_at,coalesce(reindex_allowed,true),
        coalesce(is_nsfw,false),coalesce(is_scam,false)
    FROM jsonb_populate_recordset(NULL::address_metadata,$1::jsonb)
    ON CONFLICT(address,type) DO UPDATE SET
        valid=excluded.valid, name=excluded.name, description=excluded.description, extra=excluded.extra,
        symbol=excluded.symbol, image=excluded.image, updated_at=excluded.updated_at,
        expires_at=excluded.expires_at, reindex_allowed=excluded.reindex_allowed,
        is_nsfw=excluded.is_nsfw, is_scam=excluded.is_scam
    WHERE (dst.updated_at IS NULL OR dst.updated_at<=excluded.updated_at)
      AND dst IS DISTINCT FROM excluded`

func run(ctx context.Context, target, pg, kv string, db int) error {
	if target == "" || (pg == "") == (kv == "") || db < 0 || (kv == "" && db != 0) {
		return fmt.Errorf("specify -pg and exactly one of -source-pg or -source-kvrocks")
	}
	conn, err := bootstrap.Open(ctx, target, false, "state", "standalone")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	var read, applied int64
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		write := func(batch []json.RawMessage) error {
			data, err := json.Marshal(batch)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, upsert, string(data))
			if err != nil {
				return err
			}
			read += int64(len(batch))
			applied += tag.RowsAffected()
			return nil
		}
		if pg != "" {
			return readPostgres(ctx, pg, write)
		}
		return readKvrocks(ctx, kv, db, write)
	})
	if err != nil {
		return err
	}
	log.Printf("address_metadata: read %d, applied %d", read, applied)
	return nil
}

func main() {
	target := flag.String("pg", "", "Destination state or standalone DSN")
	pg := flag.String("source-pg", "", "Legacy PostgreSQL DSN")
	kv := flag.String("source-kvrocks", "", "Legacy Kvrocks host:port (KVROCKS_USER, KVROCKS_PASSWORD)")
	db := flag.Int("source-db", 0, "Kvrocks database number")
	flag.Parse()
	if err := run(context.Background(), *target, *pg, *kv, *db); err != nil {
		log.Fatal(err)
	}
}
