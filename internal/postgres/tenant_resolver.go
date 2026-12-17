package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/tenant"
)

// TenantResolver checks the control registry for an active tenant whose
// migrated schema version matches the binary's expected version.
type TenantResolver struct {
	pool            *pgxpool.Pool
	expectedVersion int64
}

// NewTenantResolver creates a resolver that fails closed unless the tenant is
// registered active and its goose version matches expectedVersion.
func NewTenantResolver(pool *pgxpool.Pool, expectedVersion int64) *TenantResolver {
	return &TenantResolver{pool: pool, expectedVersion: expectedVersion}
}

// Resolve validates tenantID against public.tenants and the per-schema goose
// version table. Unknown/inactive tenants, invalid slugs, and schema version
// mismatches return tenant.ErrForbidden; database failures wrap their cause.
func (r *TenantResolver) Resolve(ctx context.Context, tenantID string) error {
	schema, err := tenant.SchemaName(tenantID)
	if err != nil {
		return tenant.ErrForbidden
	}
	var status, schemaName string
	err = r.pool.QueryRow(ctx,
		`SELECT status, schema_name FROM public.tenants WHERE tenant_id = $1`, tenantID,
	).Scan(&status, &schemaName)
	if errors.Is(err, pgx.ErrNoRows) {
		return tenant.ErrForbidden
	}
	if err != nil {
		return fmt.Errorf("resolve tenant %q: %w", tenantID, err)
	}
	if status != "active" || schemaName != schema {
		return tenant.ErrForbidden
	}

	var appliedVersion *int64
	query := "SELECT max(version_id) FROM " + pgx.Identifier{schemaName}.Sanitize() + ".goose_db_version"
	if err := r.pool.QueryRow(ctx, query).Scan(&appliedVersion); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			return tenant.ErrForbidden
		}
		return fmt.Errorf("check schema version for tenant %q: %w", tenantID, err)
	}
	if appliedVersion == nil || *appliedVersion != r.expectedVersion {
		return tenant.ErrForbidden
	}
	return nil
}
