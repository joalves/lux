package store_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/store"
)

// 096 adds a Run's registry grant columns on a fresh database and on one
// at 095 holding a Run, which stays a legacy Run (no grant, revision 0).
func TestRegistryAccessMigration(t *testing.T) {
	ctx := context.Background()
	owner, _ := emptyDB(t)
	if _, err := store.MigrateUpTo(ctx, owner, "lux_app", "095_control_luxd_sockets"); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `INSERT INTO tenants (id, name) VALUES ('t1', 't1');
		INSERT INTO runs (id, tenant_id, spec, state) VALUES ('r_old', 't1', '{}', 'running')`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Migrate(ctx, owner, "lux_app"); err != nil {
		t.Fatal(err)
	}
	var access *string
	var rev int
	if err := conn.QueryRow(ctx, `SELECT registry_access::text, registry_access_revision FROM runs WHERE id = 'r_old'`).Scan(&access, &rev); err != nil {
		t.Fatal(err)
	}
	if access != nil || rev != 0 {
		t.Fatalf("legacy Run: %v %d", access, rev)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO runs (id, tenant_id, spec, state, registry_access, registry_tenant_id, registry_service_account_id)
		VALUES ('r_new', 't1', '{}', 'running', '{"read":[],"push":[]}', 't1', 'sa_x')`); err != nil {
		t.Fatal(err)
	}
	// A grant needs its principal, and the principal its grant.
	for _, q := range []string{
		`INSERT INTO runs (id, tenant_id, spec, state, registry_access) VALUES ('r_bad1', 't1', '{}', 'running', '{"read":[],"push":[]}')`,
		`INSERT INTO runs (id, tenant_id, spec, state, registry_tenant_id, registry_service_account_id) VALUES ('r_bad2', 't1', '{}', 'running', 't1', 'sa_x')`,
		`INSERT INTO runs (id, tenant_id, spec, state, registry_access, registry_tenant_id, registry_service_account_id) VALUES ('r_bad3', 't1', '{}', 'running', '{"read":[],"push":[]}', 't2', 'sa_x')`,
		`UPDATE runs SET registry_access_revision = -1 WHERE id = 'r_new'`,
	} {
		if _, err := conn.Exec(ctx, q); err == nil {
			t.Errorf("accepted: %s", q)
		}
	}
	fresh, _ := testDB(t)
	fc, err := pgx.Connect(ctx, fresh)
	if err != nil {
		t.Fatal(err)
	}
	defer fc.Close(ctx)
	var n int
	if err := fc.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_name = 'runs'
		AND column_name IN ('registry_access', 'registry_access_revision', 'registry_tenant_id', 'registry_service_account_id')`).Scan(&n); err != nil || n != 4 {
		t.Fatalf("fresh database: %d columns, %v", n, err)
	}
}
