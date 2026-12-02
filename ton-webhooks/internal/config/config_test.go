package config

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCredentialFiles(t *testing.T) {
	dir := t.TempDir()
	env := map[string]string{
		"WEBHOOKS_NETWORK": "testnet", "WEBHOOKS_EGRESS_PROXY_URL": "http://proxy:4750",
	}
	secrets := map[string]string{
		"WEBHOOKS_SERVICE_DSN":    "postgres://user:private@service/db",
		"WEBHOOKS_SOURCE_DSN":     "postgres://reader:private@source/db",
		"WEBHOOKS_KVROCKS_URL":    "redis://:private@kv:6668/0",
		"WEBHOOKS_ENCRYPTION_KEY": base64.StdEncoding.EncodeToString(make([]byte, 32)),
	}
	for name, value := range secrets {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		env[name+"_FILE"] = path
	}
	get := func(k string) string { return env[k] }
	c, err := Load("worker", get)
	if err != nil || c.ServiceDSN != secrets["WEBHOOKS_SERVICE_DSN"] || c.SourceDSN != secrets["WEBHOOKS_SOURCE_DSN"] || c.KvrocksURL != secrets["WEBHOOKS_KVROCKS_URL"] {
		t.Fatal("credential files not loaded correctly", err)
	}
	for name, value := range secrets {
		env[name] = value
		if _, err := Load("worker", get); err == nil || strings.Contains(err.Error(), value) {
			t.Fatal("ambiguous secret or leaked value", name)
		}
		delete(env, name)
	}
	path := env["WEBHOOKS_SOURCE_DSN_FILE"]
	for _, value := range []string{"", strings.Repeat("x", 65537)} {
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load("worker", get); err == nil || strings.Contains(err.Error(), path) {
			t.Fatal("invalid file accepted or path leaked")
		}
	}
	env["WEBHOOKS_SOURCE_DSN_FILE"] = filepath.Join(dir, "private-missing-file")
	if _, err := Load("worker", get); err == nil || strings.Contains(err.Error(), dir) {
		t.Fatal("missing file accepted or path leaked")
	}
	// Migrations require only the service credential, even when runtime files
	// are unavailable to the migration user.
	if _, err := Load("migrate", get); err != nil {
		t.Fatal(err)
	}
}

func TestConfigurationAndSecretErrors(t *testing.T) {
	env := map[string]string{
		"WEBHOOKS_SERVICE_DSN":      "postgres://service",
		"WEBHOOKS_SOURCE_DSN":       "postgres://source",
		"WEBHOOKS_NETWORK":          "mainnet",
		"WEBHOOKS_ENCRYPTION_KEY":   base64.StdEncoding.EncodeToString(make([]byte, 32)),
		"WEBHOOKS_EGRESS_PROXY_URL": "http://proxy:4750",
	}
	get := func(k string) string { return env[k] }
	for _, role := range []string{"api", "worker"} {
		c, err := Load(role, get)
		if err != nil || c.DeliveryEnabled || c.MetricsListen != "127.0.0.1:8082" {
			t.Fatal("default must disable delivery", err)
		}
	}
	for _, name := range []string{"WEBHOOKS_NETWORK", "WEBHOOKS_ENCRYPTION_KEY", "WEBHOOKS_EGRESS_PROXY_URL", "WEBHOOKS_DELIVERY_ENABLED", "WEBHOOKS_KVROCKS_URL", "WEBHOOKS_LISTEN", "WEBHOOKS_ADMIN_LISTEN", "WEBHOOKS_METRICS_LISTEN", "WEBHOOKS_RETENTION_WARNING_BLOCKS", "WEBHOOKS_DEV_ALLOW_HTTP", "WEBHOOKS_DEV_ALLOW_PRIVATE", "WEBHOOKS_SOURCE_POOL_SIZE", "WEBHOOKS_LIVE_ROWS", "WEBHOOKS_ENDPOINT_HTTP", "WEBHOOKS_OWNER_HTTP", "WEBHOOKS_MAX_PENDING_BYTES"} {
		old := env[name]
		env[name] = "secret-invalid-value"
		_, err := Load("worker", get)
		if err == nil || strings.Contains(err.Error(), env[name]) {
			t.Fatal("missing validation or secret leaked", name)
		}
		env[name] = old
	}
	for _, addr := range []string{"127.0.0.1:8080", "127.0.0.1:8081"} {
		env["WEBHOOKS_METRICS_LISTEN"] = addr
		if _, err := Load("api", get); err == nil {
			t.Fatal("metrics shares an API listener")
		}
	}
	delete(env, "WEBHOOKS_METRICS_LISTEN")
	env["WEBHOOKS_SERVICE_POOL_SIZE"] = "1"
	if _, err := Load("worker", get); err == nil {
		t.Fatal("maintenance would exhaust the service pool")
	}
	delete(env, "WEBHOOKS_SERVICE_POOL_SIZE")
	env["WEBHOOKS_SOURCE_POOL_SIZE"] = "2"
	if _, err := Load("api", get); err != nil {
		t.Fatalf("API with two source connections: %v", err)
	}
	if _, err := Load("worker", get); err == nil {
		t.Fatal("worker needs a source connection for monitoring in addition to both scan slots")
	}
	delete(env, "WEBHOOKS_SOURCE_POOL_SIZE")
	if _, err := Load("migrate", func(k string) string {
		if k == "WEBHOOKS_SERVICE_DSN" {
			return "postgres://service"
		}
		return ""
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStandaloneRequiresExplicitQuotas(t *testing.T) {
	env := map[string]string{"WEBHOOKS_SERVICE_DSN": "postgres://service", "WEBHOOKS_SOURCE_DSN": "postgres://source", "WEBHOOKS_NETWORK": "mainnet", "WEBHOOKS_ENCRYPTION_KEY": base64.StdEncoding.EncodeToString(make([]byte, 32)), "WEBHOOKS_EGRESS_PROXY_URL": "http://proxy:4750", "WEBHOOKS_DEFAULT_OWNER": "standalone"}
	get := func(k string) string { return env[k] }
	if _, err := Load("api", get); err == nil {
		t.Fatal("standalone silently defaulted quotas")
	}
	env["WEBHOOKS_DEFAULT_MAX_SUBSCRIPTIONS"] = "5"
	env["WEBHOOKS_DEFAULT_MAX_ADDRESSES"] = "100"
	c, err := Load("api", get)
	if err != nil || c.DefaultOwner != "standalone" || c.DefaultMaxAddresses != 100 || c.AllowHTTP || c.AllowPrivate {
		t.Fatal(c, err)
	}
}

func TestSentinelConfiguration(t *testing.T) {
	env := map[string]string{
		"WEBHOOKS_SERVICE_DSN": "postgres://service", "WEBHOOKS_SOURCE_DSN": "postgres://source",
		"WEBHOOKS_NETWORK": "testnet", "WEBHOOKS_ENCRYPTION_KEY": base64.StdEncoding.EncodeToString(make([]byte, 32)),
		"WEBHOOKS_EGRESS_PROXY_URL": "http://proxy:4750", "WEBHOOKS_KVROCKS_URL": "redis://:private@kv:6668/0",
		"WEBHOOKS_KVROCKS_SENTINELS": "sentinel1:26379, sentinel2:26379", "WEBHOOKS_KVROCKS_SENTINEL_MASTER": "kvrocks-main",
	}
	get := func(k string) string { return env[k] }
	c, err := Load("worker", get)
	if err != nil || len(c.KvrocksSentinels) != 2 || c.KvrocksSentinels[1] != "sentinel2:26379" || c.KvrocksSentinelMaster != "kvrocks-main" {
		t.Fatal("Sentinel configuration not loaded", err)
	}
	for _, key := range []string{"WEBHOOKS_KVROCKS_URL", "WEBHOOKS_KVROCKS_SENTINELS", "WEBHOOKS_KVROCKS_SENTINEL_MASTER"} {
		old := env[key]
		env[key] = ""
		if _, err := Load("worker", get); err == nil {
			t.Fatal("incomplete Sentinel configuration accepted", key)
		}
		env[key] = old
	}
	for _, value := range []string{"bad-secret-address", "s:0", "s:65536", "s:26379,"} {
		env["WEBHOOKS_KVROCKS_SENTINELS"] = value
		if _, err := Load("worker", get); err == nil || strings.Contains(err.Error(), value) {
			t.Fatal("invalid Sentinel address accepted or leaked")
		}
	}
}
