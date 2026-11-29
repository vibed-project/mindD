//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgdrv "github.com/vibed-project/mindD/internal/semantic/drivers/postgres"
)

// The server relies on TableName to refuse namespaces that would share a table,
// so it must be exactly what Postgres creates.
func TestTableName_MatchesPostgres(t *testing.T) {
	ctx := context.Background()
	dsn := startPostgres(t)
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(ctx) })

	for _, ns := range []string{
		"notes", "Team-A_9", "a" + strings.Repeat("n", 53), "B" + strings.Repeat("n", 62),
	} {
		d, err := pgdrv.New(ctx, pgdrv.Options{DSN: dsn, Namespace: ns, Dimensions: 3})
		require.NoError(t, err)
		require.NoError(t, d.Close())
		var exists bool
		require.NoError(t, conn.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = current_schema() AND tablename = $1)`,
			pgdrv.TableName(ns)).Scan(&exists))
		assert.True(t, exists, "no table %q for namespace %q", pgdrv.TableName(ns), ns)
	}
}
