package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/app"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/config"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: ton-webhooks api|worker|migrate")
		os.Exit(2)
	}
	c, err := config.Load(os.Args[1], os.Getenv)
	if err != nil {
		slog.Error("configuration rejected", "reason", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := app.Run(ctx, c); err != nil {
		slog.Error("webhooks stopped", "reason", err)
		os.Exit(1)
	}
}
