package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/config"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/observability"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
	"github.com/toncenter/ton-indexer/ton-webhooks/migrations"
)

func Run(ctx context.Context, c config.Config) error {
	metrics := observability.New(string(c.Network), c.Role, c.DeliveryEnabled)
	startup, cancel := context.WithTimeout(ctx, c.DependencyTimeout)
	service, err := database.OpenServiceTraced(startup, c.ServiceDSN, c.ServicePoolSize, metrics.Tracer("service"))
	cancel()
	if err != nil {
		return errors.New("service database connection failed")
	}
	defer service.Close()
	if c.Role == "migrate" {
		migrationCtx, done := context.WithTimeout(ctx, time.Minute)
		defer done()
		return migrations.Run(migrationCtx, service)
	}
	// Pending bodies and secrets are self-contained. Source outages must not
	// prevent process startup or delivery after a restart.
	sourcePool, err := database.NewSourceTraced(ctx, c.SourceDSN, c.SourcePoolSize, metrics.Tracer("source"))
	if err != nil {
		return err
	}
	defer sourcePool.Close()
	metrics.Pool("service", service)
	metrics.Pool("source", sourcePool)
	var kvPool *strict.StrictKVPool
	if c.KvrocksURL != "" {
		if len(c.KvrocksSentinels) > 0 {
			kvPool, err = strict.NewStrictKVPoolWithSentinel(c.KvrocksURL, c.SourcePoolSize, c.KvrocksSentinels, c.KvrocksSentinelMaster)
		} else {
			kvPool, err = strict.NewStrictKVPool(c.KvrocksURL, c.SourcePoolSize)
		}
		if err != nil {
			return err
		}
		defer kvPool.Close()
	}
	reader := &source.TransactionsReader{Pool: sourcePool, Network: c.Network, KVPool: kvPool}
	state, err := store.New(service, c.EncryptionKey, c.WorkerBudgets.MaxPendingBytes)
	if err != nil {
		return err
	}
	check := func(ctx context.Context) error {
		if err := service.Ping(ctx); err != nil {
			return errors.New("service_database_unavailable")
		}
		return migrations.Check(ctx, service)
	}
	startup, cancel = context.WithTimeout(ctx, c.DependencyTimeout)
	err = check(startup)
	cancel()
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, done := context.WithTimeout(r.Context(), c.DependencyTimeout)
		defer done()
		w.Header().Set("Content-Type", "application/json")
		if err := check(ctx); err != nil {
			w.WriteHeader(503)
			_ = json.NewEncoder(w).Encode(map[string]any{"ready": false, "reason": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ready": true, "role": c.Role, "network": c.Network, "processing_implemented": true, "delivery_enabled": c.DeliveryEnabled})
	})
	sender, err := delivery.NewHTTP(c.EgressProxyURL)
	if err != nil {
		return err
	}
	defer sender.Close()
	if c.Role == "api" {
		mux.Handle("/api/webhooks/", api.New(state, reader, api.Options{Metrics: metrics, Network: c.Network, DefaultOwner: store.Owner{ID: c.DefaultOwner, MaxSubscriptions: c.DefaultMaxSubscriptions, MaxAddresses: c.DefaultMaxAddresses}, AllowHTTP: c.AllowHTTP, AllowPrivate: c.AllowPrivate, Sender: sender, DeliveryEnabled: func() bool { return c.DeliveryEnabled }}))
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 30 * time.Second}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return errors.New("cannot bind HTTP listener")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()
	serverDone := make(chan error, 3)
	var adminServer *http.Server
	if c.Role == "api" && c.AdminListen != "" {
		adminListener, e := net.Listen("tcp", c.AdminListen)
		if e != nil {
			_ = listener.Close()
			return errors.New("cannot bind private admin listener")
		}
		adminServer = &http.Server{Handler: api.NewAdmin(state), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 30 * time.Second}
		go func() { serverDone <- adminServer.Serve(adminListener) }()
	}
	var metricsServer *http.Server
	if c.MetricsListen != "" {
		ml, e := net.Listen("tcp", c.MetricsListen)
		if e != nil {
			_ = listener.Close()
			if adminServer != nil {
				_ = adminServer.Close()
			}
			return errors.New("cannot bind private metrics listener")
		}
		mm := http.NewServeMux()
		mm.Handle("GET /metrics", metrics.Handler())
		metricsServer = &http.Server{Handler: mm, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
		defer metricsServer.Close()
		go func() { serverDone <- metricsServer.Serve(ml) }()
	}
	go func() { serverDone <- server.Serve(listener) }()
	workerDone := make(chan error, 1)
	workerStarted := false
	if c.Role == "worker" {
		id := make([]byte, 16)
		if _, e := rand.Read(id); e != nil {
			_ = server.Close()
			if adminServer != nil {
				_ = adminServer.Close()
			}
			return e
		}
		w := &worker.Worker{Metrics: metrics, Store: state, Reader: reader, Jettons: &source.JettonTransfersReader{Pool: sourcePool, Network: c.Network, KVPool: kvPool, ObserveExclusion: metrics.Exclusion}, RetentionWarningBlocks: c.RetentionWarningBlocks, Sender: sender, Network: c.Network, ID: hex.EncodeToString(id), Enabled: func() bool { return c.DeliveryEnabled }}
		w.Budgets = c.WorkerBudgets
		workerStarted = true
		go func() { workerDone <- w.Run(ctx) }()
	}
	slog.Info("webhooks ready", "role", c.Role, "network", c.Network, "processing_implemented", true, "delivery_enabled", c.DeliveryEnabled)
	select {
	case <-ctx.Done():
		err = nil
	case err = <-serverDone:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	case err = <-workerDone:
		workerStarted = false
	}
	cancel()
	shutdown, done := context.WithTimeout(context.Background(), 20*time.Second)
	defer done()
	if shutdownErr := server.Shutdown(shutdown); shutdownErr != nil {
		_ = server.Close()
		if err == nil {
			err = shutdownErr
		}
	}
	if adminServer != nil {
		if e := adminServer.Shutdown(shutdown); e != nil {
			_ = adminServer.Close()
			if err == nil {
				err = e
			}
		}
	}
	if metricsServer != nil {
		if e := metricsServer.Shutdown(shutdown); e != nil && err == nil {
			err = e
		}
	}
	if workerStarted {
		<-workerDone
	}
	return err
}
