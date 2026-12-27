package postgres

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/vibed-project/mindD/internal/pgschema"
)

// Postgres cuts identifiers to this many bytes, without an error. Table and
// namespace names are ASCII, so bytes and characters are the same here.
const maxIdentifier = 63

// minDistinctSuffix is how much of "_<suffix>" must survive that cut for the
// index names of one table to stay different from each other. With fewer, two
// of them become the same name and CREATE INDEX IF NOT EXISTS silently skips
// the second; with none left, the name is the table's own and every index is
// skipped.
const minDistinctSuffix = 3

type tableIndex struct {
	// suffix distinguishes the index within its table.
	suffix string
	// definition is what follows "ON <table>".
	definition string
	// signature is a part of pg_get_indexdef's output that no other index of
	// the table has.
	signature string
}

// tableIndexes lists the secondary indexes of a namespace table.
func tableIndexes(textSearch string) []tableIndex {
	return []tableIndex{
		// The non-tombstoned set, to keep the default live-search pre-filter
		// cheap (the deleted_at IS NULL predicate is immutable).
		{"live", `(valid_from, valid_to) WHERE deleted_at IS NULL`, `(valid_from, valid_to)`},
		// The Q2 time-range pre-filter.
		{"created_at", `(created_at)`, `(created_at)`},
		// Reading and retiring one document's records.
		{"doc", `(tenant, doc_id, chunk_index) WHERE doc_id IS NOT NULL`, `(tenant, doc_id, chunk_index)`},
		// Scan's keyset paging. The primary key sorts by the database
		// collation, so it cannot serve an ORDER BY in byte order.
		{"scan", `(tenant, id COLLATE "C")`, `COLLATE "C"`},
		// ListDerived's containment lookup.
		{"derived_from", `USING gin (derived_from jsonb_path_ops)`, `derived_from jsonb_path_ops`},
		// The full-text vector of content, for the Q4 sparse lane. The config
		// is a validated identifier, safe to inline (an index expression can't
		// be parameterized).
		{"content_fts", fmt.Sprintf(`USING gin (to_tsvector('%s', content))`, textSearch), `to_tsvector(`},
	}
}

// vectorIndex is the ANN index. HNSW needs pgvector 0.5.0 or later.
var vectorIndex = tableIndex{"vector_hnsw", `USING hnsw (vector vector_cosine_ops)`, `USING hnsw`}

// catalogName is the name Postgres stores for an unquoted identifier.
func catalogName(identifier string) string {
	name := strings.ToLower(identifier)
	if len(name) > maxIdentifier {
		name = name[:maxIdentifier]
	}
	return name
}

// hashedIndexName names an index of a table whose own name leaves too little
// room. It depends on the table as Postgres knows it, so it is stable.
func hashedIndexName(table, suffix string) string {
	sum := sha256.Sum256([]byte(catalogName(table)))
	return fmt.Sprintf("semantic_ix_%x_%s", sum[:8], suffix)
}

// ensureIndex creates ix on table unless the table already has it.
func ensureIndex(ctx context.Context, db pgschema.DB, table string, ix tableIndex) error {
	// The usual name. Where it is longer than Postgres allows, it is cut but
	// still unique, and existing deployments have it under that name.
	name := table + "_" + ix.suffix
	if len(table)+minDistinctSuffix > maxIdentifier {
		// Earlier versions may have created this index under the cut name. At
		// some lengths that name could have gone to a different index, so the
		// definition decides.
		var exists bool
		err := db.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
				 WHERE i.indrelid = to_regclass($1) AND c.relname = $2
				   AND strpos(pg_get_indexdef(i.indexrelid), $3) > 0)`,
			catalogName(table), catalogName(name), ix.signature).Scan(&exists)
		if err != nil {
			return fmt.Errorf("look up %s index on %s: %w", ix.suffix, table, err)
		}
		if exists {
			return nil
		}
		name = hashedIndexName(table, ix.suffix)
	}
	if _, err := db.Exec(ctx, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s %s`, name, table, ix.definition)); err != nil {
		return fmt.Errorf("create %s index on %s: %w", ix.suffix, table, err)
	}
	return nil
}
