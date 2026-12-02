package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

// maxJSONDepth bounds object/array nesting of request bodies. The deepest
// valid request (create with filters) nests three levels.
const maxJSONDepth = 16

// Fields with defaults distinguish omission from explicit null/zero. Duplicate
// keys are rejected too, so hashing and validation see the same client request.
func decode(raw []byte, out any) error {
	if !utf8.Valid(raw) {
		return store.ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var walk func(depth int) error
	walk = func(depth int) error {
		v, err := d.Token()
		if err != nil || v == nil {
			return store.ErrInvalid
		}
		delim, ok := v.(json.Delim)
		if !ok {
			return nil
		}
		// Token streaming has no nesting limit of its own; unbounded recursion
		// would overflow the goroutine stack and kill the process.
		if depth >= maxJSONDepth {
			return store.ErrInvalid
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return err
				}
				key, ok := k.(string)
				if !ok || seen[key] {
					return store.ErrInvalid
				}
				seen[key] = true
				if err = walk(depth + 1); err != nil {
					return err
				}
			}
		case '[':
			for d.More() {
				if err := walk(depth + 1); err != nil {
					return err
				}
			}
		default:
			return store.ErrInvalid
		}
		_, err = d.Token()
		return err
	}
	if len(bytes.TrimSpace(raw)) == 0 || bytes.TrimSpace(raw)[0] != '{' {
		return store.ErrInvalid
	}
	if err := walk(0); err != nil {
		return store.ErrInvalid
	}
	if _, err := d.Token(); err != io.EOF {
		return store.ErrInvalid
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return store.ErrInvalid
	}
	return nil
}
func body(w http.ResponseWriter, r *http.Request, out any) error {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2<<20))
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			return store.ErrQuota
		}
		return store.ErrInvalid
	}
	return decode(raw, out)
}
func normalizeAddresses(in []string) ([]string, error) {
	out := make([]string, 0, len(in))
	for _, raw := range in {
		a, err := models.ParseAccountAddress(raw)
		if err != nil {
			return nil, store.ErrInvalid
		}
		canonical := string(*a)
		parts := strings.Split(canonical, ":")
		if len(parts) != 2 || (parts[0] != "0" && parts[0] != "-1") || len(parts[1]) != 64 {
			return nil, store.ErrInvalid
		}
		out = append(out, canonical)
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func normalizeFilters(raw json.RawMessage) (json.RawMessage, error) {
	f := contract.TransactionFilters{InMsgOpcodes: []string{}}
	if len(raw) > 0 {
		if err := decode(raw, &f); err != nil {
			return nil, err
		}
	}
	if len(f.InMsgOpcodes) > 100 {
		return nil, store.ErrInvalid
	}
	for i, op := range f.InMsgOpcodes {
		if !strings.HasPrefix(op, "0x") || len(op) < 3 || len(op) > 10 {
			return nil, store.ErrInvalid
		}
		v, err := strconv.ParseUint(op[2:], 16, 32)
		if err != nil {
			return nil, store.ErrInvalid
		}
		hex := strconv.FormatUint(v, 16)
		f.InMsgOpcodes[i] = "0x" + strings.Repeat("0", 8-len(hex)) + hex
	}
	slices.Sort(f.InMsgOpcodes)
	f.InMsgOpcodes = slices.Compact(f.InMsgOpcodes)
	return json.Marshal(f)
}

func subscriptionFilters(kind domain.EventType, raw json.RawMessage) (json.RawMessage, error) {
	if kind == domain.Transactions {
		return normalizeFilters(raw)
	}
	if kind != domain.JettonTransfers {
		return nil, store.ErrInvalid
	}
	f := contract.JettonFilters{Direction: contract.Both, JettonMasters: []string{}}
	if len(raw) > 0 {
		if err := decode(raw, &f); err != nil {
			return nil, err
		}
	}
	if !f.Direction.Valid() || len(f.JettonMasters) > 100 {
		return nil, store.ErrInvalid
	}
	var err error
	f.JettonMasters, err = normalizeAddresses(f.JettonMasters)
	if err != nil {
		return nil, err
	}
	return json.Marshal(f)
}
func endpoint(raw string, dev bool) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.Opaque != "" || u.Scheme != "https" && !(dev && u.Scheme == "http") {
		return "", store.ErrInvalid
	}
	if p := u.Port(); p != "" {
		n, e := strconv.Atoi(p)
		if e != nil || n < 1 || n > 65535 {
			return "", store.ErrInvalid
		}
	}
	u.Host = strings.ToLower(u.Host)
	return u.String(), nil
}

// The proxy repeats this check for every connection, including DNS changes.
func publicEndpoint(ctx context.Context, raw string) error {
	u, _ := url.Parse(raw)
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", u.Hostname())
	if err != nil || len(ips) == 0 {
		return store.ErrInvalid
	}
	for _, ip := range ips {
		if !publicIP(ip) {
			return store.ErrInvalid
		}
	}
	return nil
}

var reserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"), netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("2001::/32"),
}

func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	for _, p := range reserved {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}
func uuid(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i, c := range id {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
		} else if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
