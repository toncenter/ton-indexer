package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"math"

	"github.com/toncenter/ton-indexer/ton-index-go/internal/bootstrap"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	opChangeDNSRecord = 0x4eb1f0f9
	opEditContent     = 0x1a0b9d51
)

var walletKey = sha256.Sum256([]byte("wallet"))

// Same roots as NftItemDetectorR in tondb-scanner.
var mainnetRoots = []string{
	"0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF",
	"0:80D78A35F955A14B679FAA887FF4CD5BFC0F43B4A4EEA2A7E6927F3701B273C2",
}
var testnetRoots = []string{"0:E33ED33A42EB2032059F97D90C706F8400BB256D32139CA707F1564AD699C7DD"}

func changesWalletKey(bodyB64 string) (bool, error) {
	boc, err := base64.StdEncoding.DecodeString(bodyB64)
	if err != nil {
		return false, err
	}
	c, err := cell.FromBOC(boc)
	if err != nil {
		return false, err
	}
	s := c.BeginParse()
	op, err := s.LoadUInt(32)
	if err != nil || op != opChangeDNSRecord {
		return false, fmt.Errorf("invalid change_dns_record opcode")
	}
	// The transaction detector ignores a valid cell too short to contain a key.
	if _, err := s.LoadUInt(64); err != nil {
		return false, nil
	}
	key, err := s.LoadSlice(256)
	if err != nil {
		return false, nil
	}
	return bytes.Equal(key, walletKey[:]), nil
}

type options struct {
	pg, statePG, out string
	from, seqno      int
	testnet, dryRun  bool
}

func run(ctx context.Context, opt options) error {
	if opt.pg == "" || opt.from < 1 || opt.seqno < opt.from || opt.seqno > math.MaxInt32 {
		return fmt.Errorf("specify -pg and a valid range 1 <= -from <= -seqno")
	}
	historyRole, stateRole := "cold", "state"
	if opt.statePG == "" {
		opt.statePG = opt.pg
		historyRole, stateRole = "standalone", "standalone"
	}
	history, err := bootstrap.Open(ctx, opt.pg, true, historyRole)
	if err != nil {
		return fmt.Errorf("history: %w", err)
	}
	defer history.Close(ctx)
	state, err := bootstrap.Open(ctx, opt.statePG, opt.dryRun, stateRole)
	if err != nil {
		return fmt.Errorf("state: %w", err)
	}
	defer state.Close(ctx)

	if !opt.dryRun {
		if err := lockSnapshot(ctx, state, history, opt); err != nil {
			return err
		}
	}
	roots := mainnetRoots
	if opt.testnet {
		roots = testnetRoots
	}
	items, err := loadItems(ctx, state, roots, opt.seqno)
	if err != nil {
		return err
	}
	log.Printf("DNS snapshot at %d: %d items", opt.seqno, len(items))
	if opt.from > 1 {
		log.Printf("Partial archive: authors of records last changed before MC %d are unknown", opt.from)
	}
	if err := scan(ctx, history, items, opt.from, opt.seqno); err != nil {
		return err
	}
	writers, err := resolve(items)
	if err != nil {
		return err
	}
	if opt.out != "" {
		if err := writeJSON(opt.out, writers); err != nil {
			return err
		}
	}
	var applied int64
	if !opt.dryRun {
		applied, err = writeAll(ctx, state, writers, opt.from)
		if err != nil {
			return err
		}
	}
	log.Printf("writers %d, applied %d, dry run %v", len(writers), applied, opt.dryRun)
	return nil
}

func main() {
	var opt options
	flag.StringVar(&opt.pg, "pg", "", "PostgreSQL archive DSN (standalone or cold)")
	flag.StringVar(&opt.statePG, "state-pg", "", "State DSN when -pg points to cold")
	flag.IntVar(&opt.seqno, "seqno", 0, "Snapshot MC height, inclusive")
	flag.IntVar(&opt.from, "from", 1, "First available archive MC height, inclusive")
	flag.BoolVar(&opt.testnet, "testnet", false, "Use the testnet .ton collection")
	flag.BoolVar(&opt.dryRun, "dry-run", false, "Read and validate without writing to PostgreSQL")
	flag.StringVar(&opt.out, "out", "", "Write JSON lines sorted by NFT address")
	flag.Parse()
	if err := run(context.Background(), opt); err != nil {
		log.Fatal(err)
	}
}
