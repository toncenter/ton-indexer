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
	const ml = "00342a64d9a6ca60c905b85054d21fbb9aefc1739d5d30e30de438480b4aea91" +
		"4631789af8f8ce3406aed9b9f50a0cc13d09806e267e00517058b95a99d264bc"
	const slh = "8e060ed8829e43ff0d7c3abd893fce1c5bac36f36ea473a4ef4932955203339f" +
		"891d8d6e23791bc660cbb7b11f7cfde0f345654c451d7d6e4e1cc6063150b4f2"
	payload, err := EncodeCompactForTest(map[string]any{
		"version":                "2",
		"network_global_id":      "-239",
		"ml_dsa_44_hash":         ml,
		"slh_dsa_sha2_192s_hash": slh,
	})
	if err != nil {
		t.Fatal(err)
	}
	compactRaw := models.RawAction{Type: "create_pq_keys", Source: &wallet, Value: &value}
	if err := DecodeActionPayload(payload, &compactRaw); err != nil {
		t.Fatal(err)
	}
	cases := []models.RawAction{compactRaw}
	for _, id := range []any{float64(-239), int16(-239)} { // JSONB and MessagePack
		cases = append(cases, models.RawAction{Type: "create_pq_keys", Source: &wallet, Value: &value, Extra: map[string]any{
			"version": 2, "network_global_id": id, "ml_dsa_44_hash": ml, "slh_dsa_sha2_192s_hash": slh,
		}})
	}
	for _, raw := range cases {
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
			fields["version"] != float64(2) || fields["network_global_id"] != float64(-239) ||
			fields["ml_dsa_44_hash"] != ml || fields["slh_dsa_sha2_192s_hash"] != slh {
			t.Fatalf("unexpected details: %s", got)
		}
	}
	for _, bad := range []map[string]any{
		{"version": "256", "network_global_id": "-239"},
		{"version": "-1", "network_global_id": "-239"},
		{"version": "2", "network_global_id": "3000000000"},
		{"version": 2.5, "network_global_id": -239},
	} {
		raw := models.RawAction{Type: "create_pq_keys", Source: &wallet, Value: &value, Extra: bad}
		if _, err := ParseRawAction(&raw); err == nil {
			t.Errorf("expected error for invalid extra %v", bad)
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
