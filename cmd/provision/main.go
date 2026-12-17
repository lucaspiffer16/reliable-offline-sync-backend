package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/config"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/logging"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "provision:", err)
		os.Exit(1)
	}
}

func run() error {
	tenantID := flag.String("tenant", "", "tenant slug to provision and migrate")
	migrateAll := flag.Bool("all", false, "migrate every registered tenant")
	flag.Parse()

	if (*tenantID == "" && !*migrateAll) || (*tenantID != "" && *migrateAll) {
		flag.Usage()
		return errors.New("specify exactly one of -tenant <slug> or -all")
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger, err := logging.New(cfg.LogLevel)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	prov := provision.New(pool)
	if *migrateAll {
		results, err := prov.MigrateAll(ctx)
		for _, result := range results {
			if result.Err != nil {
				logger.Error("tenant migration failed", "tenant", result.TenantID, "error", result.Err)
				continue
			}
			logger.Info("tenant migrated", "tenant", result.TenantID)
		}
		return err
	}

	if err := prov.ProvisionTenant(ctx, *tenantID); err != nil {
		return err
	}
	logger.Info("tenant provisioned and migrated", "tenant", *tenantID)
	return nil
}
