package rowdata

import (
	"database/sql/driver"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

// Model strings retain the API representation. tonbytes can also be scanned
// directly into a byte buffer for consumers that do not need Base64.
type tonCodec string

func (c tonCodec) FormatSupported(format int16) bool {
	return format == pgtype.BinaryFormatCode || format == pgtype.TextFormatCode
}

func (c tonCodec) PreferredFormat() int16 { return pgtype.BinaryFormatCode }

func (c tonCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	if _, ok := value.([32]byte); ok && c == "tonhash" {
		return hashPlan(format)
	}
	if format == pgtype.TextFormatCode {
		return pgtype.TextCodec{}.PlanEncode(m, oid, format, value)
	}
	switch value.(type) {
	case string, pgtype.TextValuer:
		return c
	case []byte:
		if c == "tonbytes" {
			return pgtype.ByteaCodec{}.PlanEncode(m, oid, format, value)
		}
	}
	return nil
}

func (c tonCodec) Encode(value any, buf []byte) ([]byte, error) {
	s, ok := value.(string)
	if !ok {
		v, err := value.(pgtype.TextValuer).TextValue()
		if err != nil || !v.Valid {
			return nil, err
		}
		s = v.String
	}
	switch c {
	case "tonaddr":
		return appendAddress(buf, s)
	case "tonhash":
		// A 0x-prefixed hex string is an HTTP alias, outside the SQL grammar.
		if strings.TrimSpace(s) != s || len(s) > 64 {
			return nil, fmt.Errorf("expected a pgton hash")
		}
		raw, err := models.ParseHashBytes(s)
		if err != nil {
			return nil, err
		}
		return append(buf, raw...), nil
	case "tonbytes":
		if strings.ContainsAny(s, "\r\n") {
			return nil, fmt.Errorf("invalid tonbytes")
		}
		if s == "" && buf == nil {
			return []byte{}, nil
		}
		return base64.StdEncoding.Strict().AppendDecode(buf, []byte(s))
	}
	return nil, fmt.Errorf("unknown pgton type %s", c)
}

func (c tonCodec) PlanScan(m *pgtype.Map, oid uint32, format int16, target any) pgtype.ScanPlan {
	if c == "tonhash" {
		switch target.(type) {
		case *[32]byte, *models.HexHash:
			return hashPlan(format)
		}
	}
	if format == pgtype.TextFormatCode {
		return pgtype.TextCodec{}.PlanScan(m, oid, format, target)
	}
	switch target.(type) {
	case *string, pgtype.TextScanner:
		return c
	case *[]byte, pgtype.BytesScanner:
		if c == "tonbytes" {
			return pgtype.ByteaCodec{}.PlanScan(m, oid, format, target)
		}
	}
	return nil
}

func (c tonCodec) Scan(src []byte, dst any) error {
	if src == nil {
		if t, ok := dst.(pgtype.TextScanner); ok {
			return t.ScanText(pgtype.Text{})
		}
		return fmt.Errorf("cannot scan NULL into %T", dst)
	}
	s, err := c.text(src)
	if err != nil {
		return err
	}
	if t, ok := dst.(*string); ok {
		*t = s
		return nil
	}
	return dst.(pgtype.TextScanner).ScanText(pgtype.Text{String: s, Valid: true})
}

func (c tonCodec) text(src []byte) (string, error) {
	if c == "tonaddr" {
		return addressText(src)
	}
	if c == "tonhash" {
		if len(src) != 32 {
			return "", fmt.Errorf("invalid tonhash length %d", len(src))
		}
		var encoded [44]byte
		base64.StdEncoding.Encode(encoded[:], src)
		return string(encoded[:]), nil
	}
	return base64.StdEncoding.EncodeToString(src), nil
}

func (c tonCodec) DecodeDatabaseSQLValue(m *pgtype.Map, oid uint32, format int16, src []byte) (driver.Value, error) {
	return c.DecodeValue(m, oid, format, src)
}

func (c tonCodec) DecodeValue(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	if src == nil {
		return nil, nil
	}
	if format == pgtype.TextFormatCode {
		return string(src), nil
	}
	return c.text(src)
}

type hashPlan int16

func (p hashPlan) Scan(src []byte, dst any) error {
	if p == pgtype.TextFormatCode {
		b, err := models.ParseHashBytes(string(src))
		if err != nil {
			return err
		}
		src = b
	}
	if len(src) != 32 {
		return fmt.Errorf("invalid tonhash length %d", len(src))
	}
	switch v := dst.(type) {
	case *[32]byte:
		*v = [32]byte(src)
	case *models.HexHash:
		var buf [64]byte
		*v = models.HexHash(appendUpperHex(buf[:0], src))
	}
	return nil
}

func (p hashPlan) Encode(value any, buf []byte) ([]byte, error) {
	v := value.([32]byte)
	if p == pgtype.TextFormatCode {
		return base64.StdEncoding.AppendEncode(buf, v[:]), nil
	}
	return append(buf, v[:]...), nil
}

const (
	wireNone = 0x80000000
	wireVar  = 0x80010000
	wireExt  = 0x80020000
)

func appendAddress(buf []byte, s string) ([]byte, error) {
	if s != "addr_none" && (!strings.Contains(s, ":") || strings.TrimSpace(s) != s) {
		return nil, fmt.Errorf("expected a raw pgton address")
	}
	a, err := models.ParseAccountAddressStruct(s)
	if err != nil {
		return nil, err
	}
	switch a.Kind {
	case models.AddressNone:
		return binary.BigEndian.AppendUint32(buf, wireNone), nil
	case models.AddressExt:
		buf = binary.BigEndian.AppendUint32(buf, wireExt|uint32(a.ExtLen))
	case models.AddressVar:
		buf = binary.BigEndian.AppendUint32(buf, wireVar|uint32(a.AddrLen))
		buf = binary.BigEndian.AppendUint32(buf, uint32(a.Workchain))
	case models.AddressStd:
		buf = binary.BigEndian.AppendUint32(buf, uint32(a.Workchain))
	}
	digits := a.Addr
	if len(digits)%2 != 0 {
		digits += "0"
	}
	return hex.AppendDecode(buf, []byte(digits))
}

func addressText(src []byte) (string, error) {
	if len(src) < 4 {
		return "", fmt.Errorf("short tonaddr")
	}
	tag := binary.BigEndian.Uint32(src)
	src = src[4:]
	bits := 256
	var out [len("var$-2147483648:511:") + 128]byte
	buf := out[:0]
	switch {
	case tag == wireNone:
		if len(src) != 0 {
			return "", fmt.Errorf("invalid addr_none length")
		}
		return "addr_none", nil
	case tag>>16 == wireExt>>16 || tag>>16 == wireVar>>16:
		bits = int(tag & 0xffff)
		if tag>>16 == wireVar>>16 {
			if len(src) < 4 {
				return "", fmt.Errorf("missing var workchain")
			}
			buf = append(buf, "var$"...)
			buf = strconv.AppendInt(buf, int64(int32(binary.BigEndian.Uint32(src))), 10)
			buf = append(buf, ':')
			src = src[4:]
		} else {
			buf = append(buf, "ext$"...)
		}
		buf = strconv.AppendInt(buf, int64(bits), 10)
	default:
		buf = strconv.AppendInt(buf, int64(int32(tag)), 10)
	}
	if bits > 511 || len(src) != (bits+7)/8 || (bits%8 != 0 && src[len(src)-1]&(0xff>>(bits%8)) != 0) {
		return "", fmt.Errorf("invalid tonaddr payload for %d bits", bits)
	}
	buf = appendUpperHex(append(buf, ':'), src)
	if (bits+3)/4%2 != 0 {
		buf = buf[:len(buf)-1]
	}
	return string(buf), nil
}

func appendUpperHex(buf, src []byte) []byte {
	const alphabet = "0123456789ABCDEF"
	for _, b := range src {
		buf = append(buf, alphabet[b>>4], alphabet[b&15])
	}
	return buf
}
