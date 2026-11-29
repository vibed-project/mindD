//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgdrv "github.com/vibed-project/mindD/internal/semantic/drivers/postgres"
)

// indexParts identifies each secondary index by a part of its definition.
var indexParts = map[string]string{
	"live":         "(valid_from, valid_to)",
	"created_at":   "(created_at)",
	"doc":          "(tenant, doc_id, chunk_index)",
	"scan":         `COLLATE "C"`,
	"derived_from": "derived_from jsonb_path_ops",
	"content_fts":  "to_tsvector(",
	"vector_hnsw":  "USING hnsw",
}

// tableCatalogName is the name Postgres gives a namespace's table.
func tableCatalogName(namespace string) string {
	name := strings.ToLower("semantic_" + strings.ReplaceAll(namespace, "-", "_"))
	return name[:min(len(name), 63)]
}

// indexes returns the table's indexes other than the primary key, by name.
func indexes(t *testing.T, conn *pgx.Conn, namespace string) map[string]string {
	t.Helper()
	rows, err := conn.Query(context.Background(), `
		SELECT c.relname, pg_get_indexdef(i.indexrelid)
		  FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
		 WHERE i.indrelid = to_regclass($1) AND NOT i.indisprimary`, tableCatalogName(namespace))
	require.NoError(t, err)
	out := map[string]string{}
	var name, def string
	_, err = pgx.ForEachRow(rows, []any{&name, &def}, func() error {
		out[name] = def
		return nil
	})
	require.NoError(t, err)
	return out
}

// requireEveryIndexOnce checks that each index exists and none is duplicated.
func requireEveryIndexOnce(t *testing.T, got map[string]string) {
	t.Helper()
	require.Len(t, got, len(indexParts), "indexes: %v", got)
	for kind, part := range indexParts {
		n := 0
		for _, def := range got {
			if strings.Contains(def, part) {
				n++
			}
		}
		assert.Equal(t, 1, n, "%s index in %v", kind, got)
	}
}

// Postgres cuts identifiers to 63 bytes. Long namespaces must still get every
// index, and a restart must not add more.
func TestIndexes_LongNamespaces(t *testing.T) {
	ctx := context.Background()
	dsn := startPostgres(t)
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(ctx) })
	open := func(namespace string) {
		d, err := pgdrv.New(ctx, pgdrv.Options{DSN: dsn, Namespace: namespace, Dimensions: 3})
		require.NoError(t, err)
		require.NoError(t, d.Close())
	}

	// Each case gets its own first character, and so its own table.
	namespace := func(first string, length int) string { return first + strings.Repeat("n", length-1) }
	for _, ns := range []string{
		namespace("a", 1), namespace("b", 40), namespace("c", 50), namespace("d", 51),
		namespace("e", 52), namespace("f", 53), namespace("g", 54), namespace("h", 63),
		namespace("I", 53), // Postgres folds an unquoted name to lower case
	} {
		t.Run(fmt.Sprintf("%c_%d", ns[0], len(ns)), func(t *testing.T) {
			open(ns)
			first := indexes(t, conn, ns)
			requireEveryIndexOnce(t, first)
			open(ns)
			assert.Equal(t, first, indexes(t, conn, ns), "a restart changed the indexes")
		})
	}

	// Up to 51 characters the names are what they always were.
	ns := namespace("d", 51)
	for kind := range indexParts {
		name := "semantic_" + ns + "_" + kind
		assert.Contains(t, indexes(t, conn, ns), name[:min(len(name), 63)])
	}
}

// At 52 and 53 characters earlier versions created some indexes under cut
// names that say little about which index they hold. Those must be kept and
// only the missing ones added.
func TestIndexes_KeepsExistingCutNames(t *testing.T) {
	ctx := context.Background()
	dsn := startPostgres(t)
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(ctx) })

	for _, tc := range []struct {
		namespace string
		// existing holds, in creation order, the statements an earlier version
		// ran as "<table>_<suffix>".
		existing [][2]string
		kept     int
	}{
		{
			namespace: "a" + strings.Repeat("n", 51),
			existing: [][2]string{
				{"live", `(valid_from, valid_to) WHERE deleted_at IS NULL`},
				{"created_at", `(created_at)`},
				{"content_fts", `USING gin (to_tsvector('simple', content))`}, // skipped: same cut name
			},
			kept: 2,
		},
		{
			// The other order, as when full-text search came first: "_c" holds
			// the other index.
			namespace: "b" + strings.Repeat("n", 51),
			existing: [][2]string{
				{"content_fts", `USING gin (to_tsvector('simple', content))`},
				{"created_at", `(created_at)`}, // skipped
			},
			kept: 1,
		},
		{
			namespace: "c" + strings.Repeat("n", 52),
			existing: [][2]string{
				{"vector_hnsw", `USING hnsw (vector vector_cosine_ops)`},
				{"live", `(valid_from, valid_to) WHERE deleted_at IS NULL`}, // skipped
			},
			kept: 1,
		},
	} {
		table := "semantic_" + tc.namespace
		// The table as the driver creates it, then without its indexes.
		d, err := pgdrv.New(ctx, pgdrv.Options{DSN: dsn, Namespace: tc.namespace, Dimensions: 3})
		require.NoError(t, err)
		require.NoError(t, d.Close())
		for name := range indexes(t, conn, tc.namespace) {
			_, err := conn.Exec(ctx, "DROP INDEX "+name)
			require.NoError(t, err)
		}
		for _, ix := range tc.existing {
			_, err := conn.Exec(ctx, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s_%s ON %s %s", table, ix[0], table, ix[1]))
			require.NoError(t, err)
		}
		before := indexOIDs(t, conn, tc.namespace)
		require.Len(t, before, tc.kept)

		d, err = pgdrv.New(ctx, pgdrv.Options{DSN: dsn, Namespace: tc.namespace, Dimensions: 3})
		require.NoError(t, err)
		require.NoError(t, d.Close())
		requireEveryIndexOnce(t, indexes(t, conn, tc.namespace))
		after := indexOIDs(t, conn, tc.namespace)
		for name, oid := range before {
			assert.Equal(t, oid, after[name], "%s was rebuilt", name)
		}
	}
}

// indexOIDs identifies each index object, which changes if it is rebuilt.
func indexOIDs(t *testing.T, conn *pgx.Conn, namespace string) map[string]uint32 {
	t.Helper()
	rows, err := conn.Query(context.Background(), `
		SELECT c.relname, c.oid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
		 WHERE i.indrelid = to_regclass($1) AND NOT i.indisprimary`, tableCatalogName(namespace))
	require.NoError(t, err)
	out := map[string]uint32{}
	var name string
	var oid uint32
	_, err = pgx.ForEachRow(rows, []any{&name, &oid}, func() error {
		out[name] = oid
		return nil
	})
	require.NoError(t, err)
	return out
}
