package rowdata

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

func TestHexHash(t *testing.T) {
	m := pgtype.NewMap()
	const oid = 90001
	m.RegisterType(&pgtype.Type{Name: "tonhash", OID: oid, Codec: tonCodec("tonhash")})
	raw := [32]byte{1: 0xab, 31: 0xcd}
	want := models.HexHash("00AB" + strings.Repeat("00", 29) + "CD")
	for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
		src, err := m.Encode(oid, format, raw, nil)
		if err != nil {
			t.Fatal(err)
		}
		var hash *models.HexHash
		if err := m.Scan(oid, format, src, &hash); err != nil || hash == nil || *hash != want {
			t.Fatalf("format %d: hash=%v err=%v", format, hash, err)
		}
		if err := m.Scan(oid, format, nil, &hash); err != nil || hash != nil {
			t.Fatalf("format %d: NULL hash=%v err=%v", format, hash, err)
		}
		if err := m.Scan(oid, format, src[:5], new(models.HexHash)); err == nil {
			t.Fatalf("format %d: accepted a short hash", format)
		}
	}
}

func TestTONCodec(t *testing.T) {
	data, err := os.ReadFile("../models/testdata/pgton.txt")
	if err != nil {
		t.Fatal(err)
	}
	m := pgtype.NewMap()
	for i, name := range []string{"tonaddr", "tonhash", "tonbytes"} {
		elem := &pgtype.Type{Name: name, OID: uint32(90000 + i), Codec: tonCodec(name)}
		m.RegisterType(elem)
		m.RegisterType(&pgtype.Type{Name: "_" + name, OID: elem.OID + 10, Codec: &pgtype.ArrayCodec{ElementType: elem}})
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		v := strings.Split(line, "|")
		typ, _ := m.TypeForName(v[0])
		b, err := m.Encode(typ.OID, 1, v[1], nil)
		if v[2] == "-" {
			if err == nil {
				t.Fatal("accepted", line)
			}
			continue
		}
		if err != nil || b == nil || hex.EncodeToString(b) != v[3] {
			t.Fatalf("%s: %x %v", line, b, err)
		}
		var s string
		if err = m.Scan(typ.OID, 1, b, &s); err != nil || s != v[2] {
			t.Fatalf("%s: %q %v", line, s, err)
		}
		for _, format := range []int16{0, 1} {
			input := []*string{&s, nil, &s}
			arr, err := m.Encode(typ.OID+10, format, input, nil)
			if err != nil {
				t.Fatal(line, err)
			}
			var got []*string
			if err = m.Scan(typ.OID+10, format, arr, &got); err != nil || !reflect.DeepEqual(input, got) {
				t.Fatal(line, format, err, got)
			}
			if typ.Name == "tonhash" {
				var hash [32]byte
				raw, err := m.Encode(typ.OID, format, [32]byte(b), nil)
				if err != nil {
					t.Fatal(err)
				}
				if err = m.Scan(typ.OID, format, raw, &hash); err != nil || !bytes.Equal(hash[:], b) {
					t.Fatal(line, format, err)
				}
			}
		}
	}
	for _, s := range []string{"", "8000000000", "80010000", "80020005af", "80020200", "00000000"} {
		raw, _ := hex.DecodeString(s)
		if _, err := addressText(raw); err == nil {
			t.Fatal("accepted", s)
		}
	}
	for kind, s := range map[tonCodec]string{"tonaddr": "null", "tonhash": "0x" + strings.Repeat("00", 32), "tonbytes": "AA==\n"} {
		if _, err := kind.Encode(s, nil); err == nil {
			t.Fatal("accepted non-SQL input", kind, s)
		}
	}
}

func TestTONPostgres(t *testing.T) {
	dsn, ok := os.LookupEnv("PGTON_TEST_DSN")
	if !ok {
		t.Skip("set PGTON_TEST_DSN to a disposable pgton 1.0 database")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if err = RegisterTONTypes(ctx, conn); err != nil {
		t.Fatal(err)
	}
	addresses := []models.AccountAddress{"addr_none", "ext$5:A8", "var$-1001:7:AC", models.AccountAddress("0:" + strings.Repeat("FF", 32))}
	hashes := []models.HashType{models.HashType(strings.Repeat("A", 43) + "=")}
	bodies := []*models.BytesType{nil, new(models.BytesType("")), new(models.BytesType("AP8="))}
	var a []models.AccountAddress
	var h []models.HashType
	var b []*models.BytesType
	var cursor [32]byte
	var body []byte
	var addr *models.AccountAddress
	rows, err := conn.Query(ctx, "select $1::tonaddr[], $2::tonhash[], $3::tonbytes[], $4::tonhash, $5::tonbytes, $6::tonaddr",
		addresses, hashes, bodies, [32]byte{255}, []byte{0, 255}, addresses[2])
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	for _, f := range rows.FieldDescriptions() {
		if f.Format != 1 {
			t.Fatalf("not binary: %s", f.Name)
		}
	}
	if err = rows.Scan(&a, &h, &b, &cursor, &body, &addr); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, addresses) || !reflect.DeepEqual(h, hashes) || !reflect.DeepEqual(b, bodies) || cursor != [32]byte{255} || !bytes.Equal(body, []byte{0, 255}) || addr == nil || *addr != addresses[2] {
		t.Fatal(a, h, b, cursor, body, addr)
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatal(rows.Err())
	}
}
