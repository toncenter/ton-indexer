package crud

import "testing"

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
