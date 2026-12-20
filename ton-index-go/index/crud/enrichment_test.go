package crud

import (
	"reflect"
	"testing"
)

func TestNewEnrichmentReaderWithoutBackend(t *testing.T) {
	reader, err := NewEnrichmentReader(DatabaseConfig{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if reader != nil {
		t.Fatalf("expected no reader, got %T", reader)
	}
}

func TestEnrichmentReplicaRequiresPrimary(t *testing.T) {
	if _, err := NewEnrichmentReader(DatabaseConfig{StateReplica: "replica"}); err == nil {
		t.Fatal("expected error for replica without primary")
	}
}

func TestParseKvrocksSentinelAddrs(t *testing.T) {
	got := ParseKvrocksSentinelAddrs(" sentinel-1:26379, ,sentinel-2:26379 ")
	want := []string{"sentinel-1:26379", "sentinel-2:26379"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected sentinel addresses: got %v, want %v", got, want)
	}
}
