package provision

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/tenant"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

const controlTableDDL = `CREATE TABLE IF NOT EXISTS public.tenants (
	tenant_id   text PRIMARY KEY,
	schema_name text NOT NULL UNIQUE,
	status      text NOT NULL DEFAULT 'active',
	created_at  timestamptz NOT NULL DEFAULT now()
)`

// Provisioner registers tenants and runs per-schema embedded goose migrations.
type Provisioner struct {
	pool       *pgxpool.Pool
	migrations fs.FS
}

var latestVersion = sync.OnceValues(func() (int64, error) {
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		return 0, fmt.Errorf("read embedded migrations: %w", err)
	}
	var maxVersion int64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		prefix, _, ok := strings.Cut(entry.Name(), "_")
		if !ok {
			continue
		}
		version, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("parse migration version %q: %w", entry.Name(), err)
		}
		if version > maxVersion {
			maxVersion = version
		}
	}
	if maxVersion == 0 {
		return 0, errors.New("no embedded migrations found")
	}
	return maxVersion, nil
})

// LatestVersion returns the highest embedded migration version expected in
// each provisioned tenant schema.
func LatestVersion() (int64, error) {
	return latestVersion()
}

// New creates a Provisioner using the embedded tenant migrations.
func New(pool *pgxpool.Pool) *Provisioner {
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		panic(fmt.Sprintf("embedded migrations: %v", err))
	}
	return &Provisioner{pool: pool, migrations: migrations}
}

// ProvisionTenant idempotently creates the tenant schema, registers the tenant
// in public.tenants, and runs embedded migrations tracked in
// tenant_<slug>.goose_db_version.
func (p *Provisioner) ProvisionTenant(ctx context.Context, tenantID string) error {
	schema, err := tenant.SchemaName(tenantID)
	if err != nil {
		return err
	}
	if _, err := p.pool.Exec(ctx, controlTableDDL); err != nil {
		return fmt.Errorf("ensure public.tenants: %w", err)
	}
	if _, err := p.pool.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return fmt.Errorf("create schema %s: %w", schema, err)
	}
	if _, err := p.pool.Exec(ctx, `INSERT INTO public.tenants (tenant_id, schema_name)
		VALUES ($1, $2)
		ON CONFLICT (tenant_id) DO UPDATE SET schema_name = EXCLUDED.schema_name`, tenantID, schema); err != nil {
		return fmt.Errorf("register tenant %s: %w", tenantID, err)
	}
	if err := p.migrateSchema(ctx, schema); err != nil {
		return err
	}
	return nil
}

// TenantResult records the outcome of migrating one registered tenant.
type TenantResult struct {
	TenantID string
	Err      error
}

// MigrateAll runs migrations for every registered tenant and reports each
// tenant independently. Any tenant failure is returned as a non-nil error.
func (p *Provisioner) MigrateAll(ctx context.Context) ([]TenantResult, error) {
	if _, err := p.pool.Exec(ctx, controlTableDDL); err != nil {
		return nil, fmt.Errorf("ensure public.tenants: %w", err)
	}
	rows, err := p.pool.Query(ctx, `SELECT tenant_id FROM public.tenants ORDER BY tenant_id`)
	if err != nil {
		return nil, fmt.Errorf("list tenants: %w", err)
	}
	tenantIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("collect tenants: %w", err)
	}

	results := make([]TenantResult, 0, len(tenantIDs))
	var errs []error
	for _, tenantID := range tenantIDs {
		err := p.ProvisionTenant(ctx, tenantID)
		results = append(results, TenantResult{TenantID: tenantID, Err: err})
		if err != nil {
			errs = append(errs, fmt.Errorf("tenant %s: %w", tenantID, err))
		}
	}
	if len(errs) > 0 {
		return results, errors.Join(errs...)
	}
	return results, nil
}

// migrateSchema runs goose migrations against a dedicated single-connection
// database handle whose startup search_path is the tenant schema. This avoids
// session-level SET on pooled connections and keeps each schema's goose table
// inside that schema.
func (p *Provisioner) migrateSchema(ctx context.Context, schema string) error {
	connCfg := p.pool.Config().ConnConfig.Copy()
	params := maps.Clone(connCfg.RuntimeParams)
	if params == nil {
		params = map[string]string{}
	}
	params["search_path"] = schema
	connCfg.RuntimeParams = params

	sqlDB := stdlib.OpenDB(*connCfg)
	sqlDB.SetMaxOpenConns(1)
	defer func() { _ = sqlDB.Close() }()

	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, p.migrations,
		goose.WithTableName(schema+".goose_db_version"))
	if err != nil {
		return fmt.Errorf("create goose provider for %s: %w", schema, err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("migrate schema %s: %w", schema, err)
	}
	return nil
}
