package parse

import (
	"encoding/base64"
	"fmt"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// JettonInternalAmount follows JettonInternalTransfer in the action classifier:
// read through forward_ton_amount, leaving the arbitrary forward payload alone.
// A truncated header must fail even if its amount could already be read.
// The caller may fall back to the original transfer amount only for a loaded BOC.
func JettonInternalAmount(body string) (amount string, err error) {
	defer func() {
		if r := recover(); r != nil {
			amount, err = "", fmt.Errorf("invalid internal_transfer: %v", r)
		}
	}()
	b, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		return "", err
	}
	root, err := cell.FromBOC(b)
	if err != nil {
		return "", err
	}
	s := root.BeginParse()
	if s.MustLoadUInt(32) != 0x178d4519 {
		return "", fmt.Errorf("not an internal_transfer")
	}
	s.MustLoadUInt(64)
	amount = s.MustLoadBigCoins().String()
	s.MustLoadAddr()
	s.MustLoadAddr()
	s.MustLoadBigCoins()
	return amount, nil
}
