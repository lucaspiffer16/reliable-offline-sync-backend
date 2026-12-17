//go:build integration

package provision_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/testutil"
)

func TestProvisionTenantIdempotentAndMigratesPerSchema(t *testing.T) {
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, testutil.StartPostgres(t))
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	prov := provision.New(pool)
	for attempt := 1; attempt <= 2; attempt++ {
		if err := prov.ProvisionTenant(ctx, "demo"); err != nil {
			t.Fatalf("ProvisionTenant attempt %d: %v", attempt, err)
		}
	}

	var schemaName string
	if err := pool.QueryRow(ctx,
		`SELECT schema_name FROM public.tenants WHERE tenant_id = 'demo'`).Scan(&schemaName); err != nil {
		t.Fatalf("query public.tenants: %v", err)
	}
	if schemaName != "tenant_demo" {
		t.Errorf("schema_name = %q, want tenant_demo", schemaName)
	}

	var versionCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tenant_demo.goose_db_version`).Scan(&versionCount); err != nil {
		t.Fatalf("query tenant goose table: %v", err)
	}
	if versionCount == 0 {
		t.Error("tenant_demo.goose_db_version has no rows")
	}

	for _, table := range []string{"orders", "tombstones", "sync_requests", "media_assets"} {
		var regclass *string
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1)::text`, "tenant_demo."+table).Scan(&regclass); err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if regclass == nil {
			t.Errorf("table tenant_demo.%s missing", table)
		}
	}

	err = postgres.TenantTx(ctx, pool, "demo", func(tx pgx.Tx) error {
		var current string
		if err := tx.QueryRow(ctx, `SELECT current_schema()`).Scan(&current); err != nil {
			return err
		}
		if current != "tenant_demo" {
			t.Errorf("current_schema() = %q, want tenant_demo", current)
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO orders (uid, version, payload) VALUES ('ord_1', 1, '{"total":1}'::jsonb)`)
		return err
	})
	if err != nil {
		t.Fatalf("TenantTx: %v", err)
	}

	var afterSchema string
	if err := pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&afterSchema); err != nil {
		t.Fatalf("query current_schema after tx: %v", err)
	}
	if afterSchema == "tenant_demo" {
		t.Errorf("search_path leaked outside tenant transaction: current_schema() = %q", afterSchema)
	}

	results, err := prov.MigrateAll(ctx)
	if err != nil {
		t.Fatalf("MigrateAll: %v", err)
	}
	if len(results) != 1 || results[0].TenantID != "demo" || results[0].Err != nil {
		t.Errorf("MigrateAll results = %+v, want single successful demo tenant", results)
	}
}
