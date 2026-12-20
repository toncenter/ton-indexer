package detect

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func commentBody(i int) *models.BytesType {
	boc := cell.BeginCell().MustStoreUInt(0, 32).MustStoreStringSnake(fmt.Sprint(i)).EndCell().ToBOC()
	body := models.BytesType(base64.StdEncoding.EncodeToString(boc))
	return &body
}

func checkComment(t *testing.T, decoded *json.RawMessage, i int) {
	t.Helper()
	if decoded == nil {
		t.Fatalf("missing decoded body at index %d", i)
	}
	var comment struct{ Comment string }
	if err := json.Unmarshal(*decoded, &comment); err != nil || comment.Comment != fmt.Sprint(i) {
		t.Fatalf("unexpected body at index %d: %s", i, *decoded)
	}
}

func TestMarkMessagesAcrossBatches(t *testing.T) {
	msgs := make([]models.Message, maxMarkerBOCRequests+1)
	ptrs := make([]*models.Message, len(msgs))
	for i := range msgs {
		msgs[i].MessageContent = &models.MessageContent{Body: commentBody(i)}
		ptrs[i] = &msgs[i]
	}
	if err := MarkMessagesByPtr(ptrs); err != nil {
		t.Fatal(err)
	}
	for i, msg := range msgs {
		checkComment(t, msg.MessageContent.Decoded, i)
		msg.MessageContent.Decoded = nil
	}
	if err := MarkMessages(msgs); err != nil {
		t.Fatal(err)
	}
	for i, msg := range msgs {
		checkComment(t, msg.MessageContent.Decoded, i)
	}
}

func TestMarkTransferPayloadsAcrossBatches(t *testing.T) {
	const count = maxMarkerBOCRequests/2 + 1
	jettons := make([]models.JettonTransfer, count)
	nfts := make([]models.NFTTransfer, count)
	for i := range jettons {
		custom, forward := commentBody(2*i), commentBody(2*i+1)
		jettons[i] = models.JettonTransfer{CustomPayload: custom, ForwardPayload: forward}
		nfts[i] = models.NFTTransfer{CustomPayload: custom, ForwardPayload: forward}
	}
	if err := MarkJettonTransfers(jettons); err != nil {
		t.Fatal(err)
	}
	if err := MarkNFTTransfers(nfts); err != nil {
		t.Fatal(err)
	}
	for i := range jettons {
		checkComment(t, jettons[i].DecodedCustomPayload, 2*i)
		checkComment(t, jettons[i].DecodedForwardPayload, 2*i+1)
		checkComment(t, nfts[i].DecodedCustomPayload, 2*i)
		checkComment(t, nfts[i].DecodedForwardPayload, 2*i+1)
	}
}

func TestMarkOpcodeOnlyAcrossBatches(t *testing.T) {
	msgs := make([]models.Message, maxMarkerOpcodeRequests+1)
	for i := range msgs {
		op := models.OpcodeType(i)
		msgs[i].Opcode = &op
	}
	*msgs[0].Opcode = 0x5253564b
	if err := MarkMessages(msgs); err != nil {
		t.Fatal(err)
	}
	if name := msgs[0].DecodedOpcode; name == nil || *name != "reserve_keys" {
		t.Fatal("missing decoded opcode")
	}
}

func TestMarkBurnPayloadSizeLimits(t *testing.T) {
	// Fill one batch with distinct unrecognized payloads and add a valid comment.
	burns := make([]models.JettonBurn, maxMarkerBatchBOCSize/maxMarkerEncodedBOCSize)
	padding := strings.Repeat("!", maxMarkerEncodedBOCSize-1)
	for i := range burns {
		body := models.BytesType(fmt.Sprint(i) + padding)
		burns[i].CustomPayload = &body
	}
	burns = append(burns, models.JettonBurn{CustomPayload: commentBody(42)})
	if err := MarkJettonBurns(burns); err != nil {
		t.Fatal(err)
	}
	checkComment(t, burns[len(burns)-1].DecodedCustomPayload, 42)

	oversized := models.BytesType(padding + "!!")
	if err := MarkJettonBurns([]models.JettonBurn{{CustomPayload: &oversized}}); err == nil {
		t.Fatal("accepted an oversized BOC")
	}
}
