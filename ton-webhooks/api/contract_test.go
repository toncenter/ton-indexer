package contract_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/contracttest"
)

func TestOpenAPI(t *testing.T) {
	v := contracttest.New(t) // Validates OpenAPI and compiles every JSON Schema.
	for name, schema := range v.Document["components"].(map[string]any)["schemas"].(map[string]any) {
		for _, example := range optionalArray(schema.(map[string]any)["examples"]) {
			raw, err := json.Marshal(example)
			if err != nil {
				t.Fatal(err)
			}
			if err := v.Schema(name, raw); err != nil {
				t.Errorf("%s example: %v", name, err)
			}
		}
	}
	valid := []string{
		`{"url":"https://example.com/webhook","event_type":"transactions","start_mc_seqno":"latest"}`,
		`{"url":"https://example.com/webhook","event_type":"jetton_transfers","start_mc_seqno":100,"filters":{"direction":"incoming"},"addresses":[]}`,
	}
	for _, raw := range valid {
		if err := v.Schema("CreateSubscriptionRequest", []byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	invalid := []string{
		`{"url":"https://example.com","event_type":"transactions"}`,
		`{"url":"https://example.com","event_type":"transactions","start_mc_seqno":"100"}`,
		`{"url":"https://example.com","event_type":"transactions","start_mc_seqno":-1}`,
		`{"url":"https://example.com","event_type":"transactions","start_mc_seqno":"latest","filters":{"direction":"incoming"}}`,
		`{"url":"https://example.com","event_type":"jetton_transfers","start_mc_seqno":100,"filters":{"in_msg_opcodes":["0x1"]}}`,
		`{"url":"https://example.com","event_type":"transactions","start_mc_seqno":"latest","description":null}`,
		`{"url":"https://example.com","event_type":"transactions","start_mc_seqno":"latest","delivery_limits":{"max_events":501}}`,
		`{"url":"https://example.com","event_type":"transactions","start_mc_seqno":"latest","unknown":true}`,
	}
	for _, raw := range invalid {
		if err := v.Schema("CreateSubscriptionRequest", []byte(raw)); err == nil {
			t.Errorf("schema accepted %s", raw)
		}
	}
}

// x-go-type reuses the v3 serializer. A field/tag change in those external Go
// models must also update OpenAPI, including optional vs explicit-null fields.
func TestSharedModelWireShape(t *testing.T) {
	v := contracttest.New(t)
	schemas := v.Document["components"].(map[string]any)["schemas"].(map[string]any)
	types := []any{models.Transaction{}, models.Message{}, models.MessageContent{}, models.AccountState{}, models.JettonTransfer{}, models.BlockId{}, models.TransactionDescr{}, models.StoragePhase{}, models.CreditPhase{}, models.ComputePhase{}, models.ActionPhase{}, models.BouncePhase{}, models.SplitInfo{}, models.MsgSize{}}
	for _, model := range types {
		typ := reflect.TypeOf(model)
		t.Run(typ.Name(), func(t *testing.T) {
			schema := schemas[typ.Name()].(map[string]any)
			properties := schema["properties"].(map[string]any)
			required := []string{}
			for _, key := range schema["required"].([]any) {
				required = append(required, key.(string))
			}
			fields := 0
			for i := 0; i < typ.NumField(); i++ {
				f := typ.Field(i)
				tag := strings.Split(f.Tag.Get("json"), ",")
				if tag[0] == "-" {
					continue
				}
				fields++
				property, ok := properties[tag[0]].(map[string]any)
				if !ok {
					t.Errorf("missing JSON field %s", tag[0])
					continue
				}
				optional := slices.Contains(tag, "omitempty")
				if slices.Contains(required, tag[0]) == optional {
					t.Errorf("wrong required/optional flag on %s", tag[0])
				}
				ft := f.Type
				canNull := !optional && (ft.Kind() == reflect.Pointer || ft.Kind() == reflect.Map || ft.Kind() == reflect.Slice)
				for ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				var wireType string
				switch {
				case ft == reflect.TypeFor[json.RawMessage]():
					wireType = "null" // decoded enrichment disabled
				case ft.Name() == "HashType" || ft.Name() == "BytesType" || ft.Name() == "AccountAddress" || ft.Name() == "OpcodeType" || ft.Name() == "ShardId" || ft.Name() == "FinalityState":
					wireType = "string"
				case slices.Contains(tag, "string"):
					wireType = "string"
				default:
					switch ft.Kind() {
					case reflect.String:
						wireType = "string"
					case reflect.Bool:
						wireType = "boolean"
					case reflect.Slice:
						wireType = "array"
					case reflect.Map, reflect.Struct:
						wireType = "object"
					default:
						wireType = "integer"
					}
				}
				got := schemaTypes(property, schemas)
				if !got[wireType] {
					t.Errorf("%s: Go emits %s; schema allows %v", tag[0], wireType, got)
				}
				if wireType != "null" && got["null"] != canNull {
					t.Errorf("%s: nullable=%t, want %t", tag[0], got["null"], canNull)
				}
			}
			if fields != len(properties) {
				t.Errorf("schema has %d fields; Go has %d", len(properties), fields)
			}
		})
	}
}

func TestSharedModelWireValues(t *testing.T) {
	v := contracttest.New(t)
	address := models.MustParseAccountAddress("0:" + strings.Repeat("A", 64))
	none := models.MustParseAccountAddress("addr_none")
	for _, tc := range []struct {
		name, schema string
		value        any
	}{
		{
			name: "jetton without response destination", schema: "JettonTransfer",
			value: &models.JettonTransfer{
				QueryId: "0", Amount: "1",
				Source: address, Destination: address, SourceWallet: address, JettonMaster: address,
				TransactionHash:     models.HashType(strings.Repeat("A", 43) + "="),
				ResponseDestination: &none,
			},
		},
		{
			name: "shard with leading zero", schema: "BlockId",
			value: &models.BlockId{Workchain: 0, Shard: 0x0800000000000000, Seqno: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			if err := v.Schema(tc.schema, raw); err != nil {
				t.Fatalf("shared model JSON %s violates OpenAPI: %v", raw, err)
			}
		})
	}
}

func schemaTypes(s map[string]any, schemas map[string]any) map[string]bool {
	out := map[string]bool{}
	if ref, ok := s["$ref"].(string); ok {
		return schemaTypes(schemas[strings.TrimPrefix(ref, "#/components/schemas/")].(map[string]any), schemas)
	}
	switch typ := s["type"].(type) {
	case string:
		out[typ] = true
	case []any:
		for _, typ := range typ {
			out[typ.(string)] = true
		}
	}
	for _, key := range []string{"anyOf", "oneOf", "allOf"} {
		for _, part := range optionalArray(s[key]) {
			for typ := range schemaTypes(part.(map[string]any), schemas) {
				out[typ] = true
			}
		}
	}
	return out
}
func optionalArray(v any) []any { a, _ := v.([]any); return a }
