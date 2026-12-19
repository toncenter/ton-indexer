package detect

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestMarkMessagesAcrossBatches(t *testing.T) {
	msgs := make([]*models.Message, maxMarkerBOCRequests+1)
	for i := range msgs {
		boc := cell.BeginCell().MustStoreUInt(0, 32).MustStoreStringSnake(fmt.Sprint(i)).EndCell().ToBOC()
		body := models.BytesType(base64.StdEncoding.EncodeToString(boc))
		msgs[i] = &models.Message{MessageContent: &models.MessageContent{Body: &body}}
	}
	if err := MarkMessagesByPtr(msgs); err != nil {
		t.Fatal(err)
	}
	for i, msg := range msgs {
		decoded := msg.MessageContent.Decoded
		if decoded == nil {
			t.Fatalf("missing decoded body at index %d", i)
		}
		var comment struct{ Comment string }
		if err := json.Unmarshal(*decoded, &comment); err != nil || comment.Comment != fmt.Sprint(i) {
			t.Fatalf("unexpected body at index %d: %s", i, *decoded)
		}
	}
}
