package models

import (
	"encoding/base64"
	"encoding/hex"
	"os"
	"strings"
	"testing"
)

func TestPgtonValues(t *testing.T) {
	data, err := os.ReadFile("testdata/pgton.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		fields := strings.Split(line, "|")
		kind, input, want, wire := fields[0], fields[1], fields[2], fields[3]
		var got string
		var err error
		switch kind {
		case "tonaddr":
			var addr *AccountAddress
			addr, err = ParseAccountAddress(input)
			if err == nil {
				got = addr.String()
			}
		case "tonhash", "tonbytes":
			var raw []byte
			if kind == "tonhash" {
				raw, err = ParseHashBytes(input)
			} else {
				raw, err = base64.StdEncoding.Strict().DecodeString(input)
			}
			if err == nil && hex.EncodeToString(raw) != wire {
				t.Fatalf("%s decoded to %x", input, raw)
			}
			got = base64.StdEncoding.EncodeToString(raw)
		default:
			t.Fatal(kind)
		}
		if (err != nil) != (want == "-") || (err == nil && got != want) {
			t.Errorf("%s %q: got %q, %v, want %q", kind, input, got, err, want)
		}
	}
}
