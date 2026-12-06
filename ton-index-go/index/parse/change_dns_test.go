package parse

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

func TestParseRawActionChangeDNSValue(t *testing.T) {
	str := func(s string) *string { return &s }

	tests := []struct {
		name   string
		schema *string
		value  *string
		want   models.ActionDetailsChangeDnsValue
	}{
		{
			name:   "DNSText",
			schema: str("DNSText"),
			value:  str("example text"),
			want:   models.ActionDetailsChangeDnsValue{SumType: str("DNSText"), DnsText: str("example text")},
		},
		{
			name:   "DNSStorageAddress",
			schema: str("DNSStorageAddress"),
			value:  str("ab01"),
			want:   models.ActionDetailsChangeDnsValue{SumType: str("DNSStorageAddress"), DnsStorageAddress: str("ab01")},
		},
		{
			name:   "DNSSmcAddress",
			schema: str("DNSSmcAddress"),
			value:  str("0:1111"),
			want:   models.ActionDetailsChangeDnsValue{SumType: str("DNSSmcAddress"), DnsSmcAddress: str("0:1111")},
		},
		{
			name:   "DNSAdnlAddress",
			schema: str("DNSAdnlAddress"),
			value:  str("cd02"),
			want:   models.ActionDetailsChangeDnsValue{SumType: str("DNSAdnlAddress"), DnsAdnlAddress: str("cd02")},
		},
		{
			name:   "DNSNextResolver",
			schema: str("DNSNextResolver"),
			value:  str("0:2222"),
			want:   models.ActionDetailsChangeDnsValue{SumType: str("DNSNextResolver"), DnsNextResolverAddress: str("0:2222")},
		},
		{
			name: "nil schema",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			act, err := ParseRawAction(&models.RawAction{
				Type:                       "change_dns",
				ChangeDNSRecordValueSchema: tt.schema,
				ChangeDNSRecordValue:       tt.value,
			})
			if err != nil {
				t.Fatalf("ParseRawAction returned error: %v", err)
			}
			details, ok := act.Details.(*models.ActionDetailsChangeDns)
			if !ok {
				t.Fatalf("act.Details has type %T, want *models.ActionDetailsChangeDns", act.Details)
			}
			if !reflect.DeepEqual(details.Value, tt.want) {
				gotJSON, _ := json.Marshal(details.Value)
				wantJSON, _ := json.Marshal(tt.want)
				t.Fatalf("value = %s, want %s", gotJSON, wantJSON)
			}
		})
	}
}
