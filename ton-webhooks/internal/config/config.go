package config

import (
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

type Config struct {
	Role                                         string
	Network                                      domain.Network
	ServiceDSN, SourceDSN, KvrocksURL            string
	KvrocksSentinels                             []string
	KvrocksSentinelMaster                        string
	EncryptionKey                                [32]byte
	EgressProxyURL                               string
	DeliveryEnabled                              bool
	Listen                                       string
	AdminListen                                  string
	MetricsListen                                string
	RetentionWarningBlocks                       int
	DependencyTimeout                            time.Duration
	DefaultOwner                                 string
	DefaultMaxSubscriptions, DefaultMaxAddresses int
	AllowHTTP, AllowPrivate                      bool
	ServicePoolSize, SourcePoolSize              int
	WorkerBudgets                                worker.Budgets
}

// Load never includes secret values in errors. DSNs are parsed by pgx later.
func Load(role string, get func(string) string) (Config, error) {
	c := Config{Role: role, DependencyTimeout: 5 * time.Second}
	if role != "api" && role != "worker" && role != "migrate" {
		return c, errors.New("command must be api, worker or migrate")
	}
	var err error
	c.ServiceDSN, err = secret(get, "WEBHOOKS_SERVICE_DSN")
	if err != nil {
		return c, err
	}
	if c.ServiceDSN == "" {
		return c, errors.New("WEBHOOKS_SERVICE_DSN is required")
	}
	if role == "migrate" {
		return c, nil
	}
	c.Network = domain.Network(get("WEBHOOKS_NETWORK"))
	if c.Network != domain.Mainnet && c.Network != domain.Testnet {
		return c, errors.New("WEBHOOKS_NETWORK must be mainnet or testnet")
	}
	c.SourceDSN, err = secret(get, "WEBHOOKS_SOURCE_DSN")
	if err != nil {
		return c, err
	}
	if c.SourceDSN == "" {
		return c, errors.New("WEBHOOKS_SOURCE_DSN is required")
	}
	key, err := secret(get, "WEBHOOKS_ENCRYPTION_KEY")
	if err != nil {
		return c, err
	}
	k, err := base64.StdEncoding.Strict().DecodeString(key)
	if err != nil || len(k) != len(c.EncryptionKey) {
		return c, errors.New("WEBHOOKS_ENCRYPTION_KEY must be base64 of 32 bytes")
	}
	copy(c.EncryptionKey[:], k)
	c.EgressProxyURL = get("WEBHOOKS_EGRESS_PROXY_URL")
	if err := validateURL(c.EgressProxyURL, "http", "https"); err != nil {
		return c, errors.New("WEBHOOKS_EGRESS_PROXY_URL must be an HTTP proxy URL")
	}
	c.KvrocksURL, err = secret(get, "WEBHOOKS_KVROCKS_URL")
	if err != nil {
		return c, err
	}
	if c.KvrocksURL != "" {
		if err := validateURL(c.KvrocksURL, "redis", "rediss"); err != nil {
			return c, errors.New("WEBHOOKS_KVROCKS_URL must identify one Redis-compatible node")
		}
	}
	c.KvrocksSentinelMaster = get("WEBHOOKS_KVROCKS_SENTINEL_MASTER")
	if raw := get("WEBHOOKS_KVROCKS_SENTINELS"); raw != "" {
		for _, value := range strings.Split(raw, ",") {
			addr := strings.TrimSpace(value)
			host, port, err := net.SplitHostPort(addr)
			n, portErr := strconv.Atoi(port)
			if err != nil || host == "" || portErr != nil || n < 1 || n > 65535 {
				return c, errors.New("WEBHOOKS_KVROCKS_SENTINELS must contain host:port addresses")
			}
			c.KvrocksSentinels = append(c.KvrocksSentinels, addr)
		}
	}
	if (len(c.KvrocksSentinels) > 0) != (c.KvrocksSentinelMaster != "") ||
		(len(c.KvrocksSentinels) > 0 && c.KvrocksURL == "") {
		return c, errors.New("Kvrocks Sentinel requires its addresses, master name and data URL")
	}
	if raw := get("WEBHOOKS_DELIVERY_ENABLED"); raw != "" {
		c.DeliveryEnabled, err = strconv.ParseBool(raw)
		if err != nil {
			return c, errors.New("WEBHOOKS_DELIVERY_ENABLED must be a boolean")
		}
	}
	c.DefaultOwner = get("WEBHOOKS_DEFAULT_OWNER")
	for name, target := range map[string]*bool{"WEBHOOKS_DEV_ALLOW_HTTP": &c.AllowHTTP, "WEBHOOKS_DEV_ALLOW_PRIVATE": &c.AllowPrivate} {
		if raw := get(name); raw != "" {
			*target, err = strconv.ParseBool(raw)
			if err != nil {
				return c, errors.New(name + " must be a boolean")
			}
		}
	}
	if c.DefaultOwner != "" {
		for name, target := range map[string]*int{"WEBHOOKS_DEFAULT_MAX_SUBSCRIPTIONS": &c.DefaultMaxSubscriptions, "WEBHOOKS_DEFAULT_MAX_ADDRESSES": &c.DefaultMaxAddresses} {
			*target, err = strconv.Atoi(get(name))
			if err != nil || *target < 0 {
				return c, errors.New(name + " must be a nonnegative integer in standalone mode")
			}
		}
	}
	c.Listen = get("WEBHOOKS_LISTEN")
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8080"
	}
	_, port, err := net.SplitHostPort(c.Listen)
	n, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || n < 1 || n > 65535 {
		return c, errors.New("WEBHOOKS_LISTEN must be host:port")
	}
	c.AdminListen = get("WEBHOOKS_ADMIN_LISTEN")
	if c.AdminListen == "" {
		c.AdminListen = "127.0.0.1:8081"
	}
	_, port, err = net.SplitHostPort(c.AdminListen)
	n, portErr = strconv.Atoi(port)
	if err != nil || portErr != nil || n < 1 || n > 65535 || c.AdminListen == c.Listen {
		return c, errors.New("WEBHOOKS_ADMIN_LISTEN must be a separate private host:port")
	}
	c.MetricsListen = get("WEBHOOKS_METRICS_LISTEN")
	if c.MetricsListen == "" {
		c.MetricsListen = "127.0.0.1:8082"
	}
	_, port, err = net.SplitHostPort(c.MetricsListen)
	n, portErr = strconv.Atoi(port)
	if err != nil || portErr != nil || n < 1 || n > 65535 || c.MetricsListen == c.Listen || c.MetricsListen == c.AdminListen {
		return c, errors.New("WEBHOOKS_METRICS_LISTEN must be a separate private host:port")
	}
	c.RetentionWarningBlocks = 1000
	if raw := get("WEBHOOKS_RETENTION_WARNING_BLOCKS"); raw != "" {
		c.RetentionWarningBlocks, err = strconv.Atoi(raw)
		if err != nil || c.RetentionWarningBlocks < 0 || c.RetentionWarningBlocks > 2147483647 {
			return c, errors.New("WEBHOOKS_RETENTION_WARNING_BLOCKS must be a nonnegative int32")
		}
	}
	if err := loadBudgets(&c, get); err != nil {
		return c, err
	}
	return c, nil
}

// systemd LoadCredential exposes secrets as files, without putting them in the
// process environment. Never include the file path or OS error in diagnostics.
func secret(get func(string) string, name string) (string, error) {
	value, path := get(name), get(name+"_FILE")
	if path == "" {
		return value, nil
	}
	if value != "" {
		return "", errors.New(name + " and " + name + "_FILE are mutually exclusive")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", errors.New("cannot read " + name + "_FILE")
	}
	defer f.Close()
	const maxSize = 64 << 10
	b, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	if err != nil || len(b) > maxSize {
		return "", errors.New("cannot read " + name + "_FILE")
	}
	value = strings.TrimSpace(string(b))
	if value == "" {
		return "", errors.New(name + "_FILE is empty")
	}
	return value, nil
}

func validateURL(raw string, schemes ...string) error {
	u, err := url.Parse(raw)
	if err == nil && u.Hostname() != "" && u.Fragment == "" {
		for _, scheme := range schemes {
			if u.Scheme == scheme {
				return nil
			}
		}
	}
	return errors.New("invalid URL")
}
