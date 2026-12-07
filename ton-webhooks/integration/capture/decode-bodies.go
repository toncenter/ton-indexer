// Fixture probe: decode message_contents payloads without invoking CRUD fallbacks.
// Run from ton-index-go: go run ../ton-webhooks/integration/capture/decode-bodies.go < payloads.json
package main

import (
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func decode(raw json.RawMessage, stateInit bool) (result map[string]any) {
	result = map[string]any{}
	// MustLoad helpers panic on malformed TL-B; report that input independently.
	defer func() {
		if err := recover(); err != nil {
			result["decode_error"] = fmt.Sprint(err)
		}
	}()
	var payload struct {
		Hash string `json:"hash"`
		Body string `json:"body"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		result["decode_error"] = err.Error()
		return
	}
	boc, err := base64.StdEncoding.DecodeString(payload.Body)
	if err != nil {
		result["decode_error"] = err.Error()
		return
	}
	root, err := cell.FromBOC(boc)
	if err != nil {
		result["decode_error"] = err.Error()
		return
	}
	result["hash_matches"] = base64.StdEncoding.EncodeToString(root.Hash()) == payload.Hash
	if stateInit {
		var init tlb.StateInit
		if err := tlb.LoadFromCell(&init, root.BeginParse()); err != nil {
			result["decode_error"] = err.Error()
			return
		}
		result["address_hash"] = fmt.Sprintf("%X", root.Hash())
		if init.Code == nil || init.Data == nil {
			result["decode_error"] = "StateInit has no code or data"
			return
		}
		code := base64.StdEncoding.EncodeToString(init.Code.Hash())
		result["code_hash"] = code
		result["code_cell_type"] = init.Code.GetType()
		if init.Code.GetType() == cell.LibraryCellType {
			library := init.Code.BeginParse()
			library.MustLoadUInt(8)
			result["library_hash"] = base64.StdEncoding.EncodeToString(library.MustLoadSlice(256))
		}
		// These labels come from index/detect/interfaces.go. Recognizing a
		// label and parsing initial data is NOT proof of the executed code.
		families := map[string]string{
			"vrBoPr64kn/p/I7AoYvH3ReJlomCWhIeq0bFo6hg0M4=": "jetton_wallet_v1",
			"jSjqQht36AX+pSrPM1KWSZ8Drsjp/SHdtfJWSqZcSN4=": "jetton_wallet_v2",
			"iUaPAseOVwgC45l5yFFvw43wfqdqSDV+BTbyuns+43s=": "jetton_wallet_governed",
		}
		family := families[code]
		result["interface_label"] = family
		if family == "" {
			return
		}
		s := init.Data.BeginParse()
		if family == "jetton_wallet_governed" || family == "jetton_wallet_v2" {
			result["initial_status"] = s.MustLoadUInt(4)
		}
		result["initial_balance"] = s.MustLoadBigCoins().String()
		result["owner"] = s.MustLoadAddr().StringRaw()
		result["master"] = s.MustLoadAddr().StringRaw()
		if family == "jetton_wallet_v1" {
			walletCode := s.MustLoadRef()
			result["stored_wallet_code_hash"] = base64.StdEncoding.EncodeToString(walletCode.MustToCell().Hash())
		}
		return
	}
	s := root.BeginParse()
	if s.BitsLeft() < 32 {
		return
	}
	op := s.MustLoadUInt(32)
	result["opcode"] = fmt.Sprintf("0x%08x", op)
	if op == 0xffffffff {
		if s.BitsLeft() >= 32 {
			result["bounced_opcode"] = fmt.Sprintf("0x%08x", s.MustLoadUInt(32))
		}
		return
	}
	if op != 0x178d4519 {
		return
	}
	result["query_id"] = fmt.Sprint(s.MustLoadUInt(64))
	result["amount"] = s.MustLoadBigCoins().String()
	result["from"] = s.MustLoadAddr().StringRaw()
	result["response_address"] = s.MustLoadAddr().StringRaw()
	result["forward_ton_amount"] = s.MustLoadBigCoins().String()
	byRef := s.MustLoadBoolBit()
	result["forward_payload_by_ref"] = byRef
	if byRef {
		s = s.MustLoadRef()
	}
	if s.BitsLeft() >= 32 {
		result["forward_payload_opcode"] = fmt.Sprintf("0x%08x", s.MustLoadUInt(32))
	}
	return
}

func main() {
	stateInit := flag.Bool("state-init", false, "decode only StateInit payloads supplied on stdin")
	flag.Parse()
	var payloads map[string]json.RawMessage
	if err := json.NewDecoder(os.Stdin).Decode(&payloads); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	results := make(map[string]map[string]any)
	for key, raw := range payloads {
		if strings.Contains(key, ":message_contents:") && string(raw) != "null" {
			results[key] = decode(raw, *stateInit)
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(results); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
