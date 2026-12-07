// Offline testnet-only signing helper. Private keys are read from a 0600 file;
// this executable never connects to the network or prints a private key.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton/jetton"
	"github.com/xssnick/tonutils-go/ton/wallet"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type secrets struct {
	PrivateKey string `json:"private_key"`
	Address    string `json:"address"`
}
type request struct {
	Wallet        string `json:"wallet"`
	Seqno         uint32 `json:"seqno"`
	Initialized   bool   `json:"initialized"`
	To            string `json:"to"`
	Amount        string `json:"amount"`
	Comment       string `json:"comment"`
	JettonWallet  string `json:"jetton_wallet"`
	JettonAmount  string `json:"jetton_amount"`
	ForwardAmount string `json:"forward_amount"`
	QueryID       uint64 `json:"query_id"`
	Bounce        bool   `json:"bounce"`
}

func loadKey(path string) (ed25519.PrivateKey, error) {
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("private key file must exist and have mode 0600")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("cannot read private key file")
	}
	var s secrets
	if json.Unmarshal(b, &s) != nil {
		return nil, errors.New("invalid key file")
	}
	key, err := hex.DecodeString(s.PrivateKey)
	if err != nil || len(key) != ed25519.PrivateKeySize {
		return nil, errors.New("expected a 64-byte Ed25519 private key")
	}
	derived := ed25519.NewKeyFromSeed(key[:ed25519.SeedSize])
	if !ed25519.PublicKey(key[32:]).Equal(derived.Public()) {
		return nil, errors.New("private key public half does not match seed")
	}
	return ed25519.PrivateKey(key), nil
}
func buildWallet(key ed25519.PrivateKey) (*wallet.Wallet, error) {
	return wallet.FromPrivateKey(nil, key, wallet.ConfigV5R1Final{NetworkGlobalID: -3, Workchain: 0})
}
func raw(a *address.Address) string { return a.StringRaw() }
func run() error {
	if len(os.Args) != 3 {
		return errors.New("usage: signer {inspect|sign} PRIVATE_RUNTIME_DIR")
	}
	dir := os.Args[2]
	a, err := loadKey(filepath.Join(dir, "secrets.json"))
	if err != nil {
		return err
	}
	aw, err := buildWallet(a)
	if err != nil {
		return err
	}
	data, _ := os.ReadFile(filepath.Join(dir, "secrets.json"))
	var s secrets
	_ = json.Unmarshal(data, &s)
	expected, err := address.ParseAddr(s.Address)
	if err != nil || !expected.Equals(aw.WalletAddress()) {
		return errors.New("provided key does not derive the configured testnet V5R1 address")
	}
	second := filepath.Join(dir, "second-wallet.json")
	if _, err = os.Stat(second); os.IsNotExist(err) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		b, _ := json.Marshal(secrets{PrivateKey: hex.EncodeToString(key)})
		f, err := os.OpenFile(second, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, err = f.Write(b)
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	b, err := loadKey(second)
	if err != nil {
		return err
	}
	bw, err := buildWallet(b)
	if err != nil {
		return err
	}
	if os.Args[1] == "inspect" {
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"a": raw(aw.WalletAddress()), "b": raw(bw.WalletAddress()), "wallet_version": "V5R1", "network_global_id": -3})
	}
	if os.Args[1] != "sign" {
		return errors.New("unknown command")
	}
	var r request
	if json.NewDecoder(os.Stdin).Decode(&r) != nil {
		return errors.New("invalid signing request")
	}
	w := aw
	if r.Wallet == "b" {
		w = bw
	} else if r.Wallet != "a" {
		return errors.New("wallet must be a or b")
	}
	w.GetSpec().(*wallet.SpecV5R1Final).SetSeqnoFetcher(func(context.Context, uint32) (uint32, error) { return r.Seqno, nil })
	w.GetSpec().(*wallet.SpecV5R1Final).SetMessagesTTL(300)
	dst, err := address.ParseAddr(r.To)
	if err != nil {
		dst, err = address.ParseRawAddr(r.To)
	}
	if err != nil {
		return errors.New("invalid destination")
	}
	amount, err := tlb.FromNanoTONStr(r.Amount)
	if err != nil {
		return errors.New("invalid TON amount")
	}
	var body *cell.Cell
	if r.JettonWallet != "" {
		jw, err := address.ParseAddr(r.JettonWallet)
		if err != nil {
			jw, err = address.ParseRawAddr(r.JettonWallet)
		}
		if err != nil {
			return errors.New("invalid jetton wallet")
		}
		jamount, err := tlb.FromNanoTONStr(r.JettonAmount)
		if err != nil {
			return errors.New("invalid jetton amount")
		}
		forward, err := tlb.FromNanoTONStr(r.ForwardAmount)
		if err != nil {
			return errors.New("invalid forward TON amount")
		}
		comment, err := wallet.CreateCommentCell(r.Comment)
		if err != nil {
			return err
		}
		body, err = tlb.ToCell(jetton.TransferPayload{QueryID: r.QueryID, Amount: jamount, Destination: dst, ResponseDestination: w.WalletAddress(), ForwardTONAmount: forward, ForwardPayload: comment})
		if err != nil {
			return err
		}
		dst = jw
	} else {
		body, err = wallet.CreateCommentCell(r.Comment)
		if err != nil {
			return err
		}
	}
	msg := &wallet.Message{Mode: wallet.PayGasSeparately + wallet.IgnoreErrors, InternalMessage: &tlb.InternalMessage{IHRDisabled: true, Bounce: r.Bounce, DstAddr: dst, Amount: amount, Body: body}}
	ext, err := w.PrepareExternalMessageForMany(context.Background(), !r.Initialized, []*wallet.Message{msg})
	if err != nil {
		return err
	}
	c, err := tlb.ToCell(ext)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"boc": base64.StdEncoding.EncodeToString(c.ToBOC()), "message_hash": base64.StdEncoding.EncodeToString(c.Hash()), "body_hash": base64.StdEncoding.EncodeToString(ext.Body.Hash()), "wallet": raw(w.WalletAddress()), "seqno": r.Seqno})
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
