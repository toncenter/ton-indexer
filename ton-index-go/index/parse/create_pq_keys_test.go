package parse

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

func TestCreatePqKeysDetails(t *testing.T) {
	wallet := models.AccountAddress("0:007F71DC28E7578E06BD16BBE15361DDDFA56A40222DC4910261E05AA6C14BCE")
	value := "1000000"
	const ml = "7d6eb0d31ed1d0f7e1e0d8f9a14393b19d8012839f853b6cca00fa216d273193"
	const slh = "0c64005c721ef45377a68c08d55ce5f9b0b02b7784685e95cab78c186faf8661"
	for _, id := range []any{float64(-239), int16(-239)} { // JSONB and MessagePack
		raw := models.RawAction{Type: "create_pq_keys", Source: &wallet, Value: &value, Extra: map[string]any{
			"version": 1, "network_global_id": id, "ml_dsa_44_hash": ml, "slh_dsa_sha2_192s_hash": slh,
		}}
		action, err := ParseRawAction(&raw)
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.Marshal(action.Details)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(got, &fields); err != nil {
			t.Fatal(err)
		}
		if fields["wallet"] != string(wallet) || fields["value"] != value ||
			fields["version"] != float64(1) || fields["network_global_id"] != float64(-239) ||
			fields["ml_dsa_44_hash"] != ml || fields["slh_dsa_sha2_192s_hash"] != slh {
			t.Fatalf("unexpected details: %s", got)
		}
	}
	for _, version := range []string{"v1", "v6", "v7", "latest", "create_pq_keys"} {
		types := models.ExpandActionTypeShortcuts([]string{version})
		want := version != "v1" && version != "v6"
		if slices.Contains(types, "create_pq_keys") != want {
			t.Errorf("unexpected support for create_pq_keys in %s", version)
		}
	}
}
