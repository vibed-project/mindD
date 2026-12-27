// Package postgres implements the graph driver over Postgres — the first
// production graph backend (ADR-0002 §6). It stores nodes and edges in two
// shared tables keyed by (namespace, id) and answers Neighbors/Traverse by
// fetching adjacency from the (namespace, from_id) / (namespace, to_id) indexes
// and running the bounded walk in Go, mirroring the in-memory reference driver.
// It trades traversal throughput (per-frontier-node queries, no server-side
// recursive CTE) for a faithful, portable implementation of the same
// hard-capped contract.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vibed-project/mindD/internal/graph"
	"github.com/vibed-project/mindD/internal/lineage"
	"github.com/vibed-project/mindD/internal/pgschema"
)

// Options configures a Driver.
type Options struct {
	DSN            string
	MaxConns       int32
	SkipMigrations bool // skip table creation (external migration manages it)
}

// Driver implements graph.Driver against Postgres. It is shared across
// namespaces (the namespace is a column, not a table prefix).
type Driver struct {
	pool *pgxpool.Pool
}

// New opens a pool and ensures the schema, returning a Driver. Caller Closes.
func New(ctx context.Context, opts Options) (*Driver, error) {
	if opts.DSN == "" {
		return nil, errors.New("graph/postgres: dsn required")
	}
	pcfg, err := pgxpool.ParseConfig(opts.DSN)
	if err != nil {
		return nil, fmt.Errorf("graph/postgres: parse dsn: %w", err)
	}
	if opts.MaxConns > 0 {
		pcfg.MaxConns = opts.MaxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, fmt.Errorf("graph/postgres: pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("graph/postgres: ping: %w", err)
	}
	if !opts.SkipMigrations {
		if err := pgschema.Locked(ctx, pool, func(db pgschema.DB) error { return ensureSchema(ctx, db) }); err != nil {
			pool.Close()
			return nil, fmt.Errorf("graph/postgres: ensure schema: %w", err)
		}
	}
	return &Driver{pool: pool}, nil
}

func (d *Driver) Close() error {
	d.pool.Close()
	return nil
}

func ensureSchema(ctx context.Context, db pgschema.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS graph_nodes (
			namespace  text        NOT NULL,
			id         text        NOT NULL,
			labels     text[]      NOT NULL DEFAULT '{}',
			props      jsonb       NOT NULL DEFAULT '{}',
			created_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (namespace, id)
		)`,
		`CREATE TABLE IF NOT EXISTS graph_edges (
			namespace  text        NOT NULL,
			id         text        NOT NULL,
			type       text        NOT NULL,
			from_id    text        NOT NULL,
			to_id      text        NOT NULL,
			props      jsonb       NOT NULL DEFAULT '{}',
			created_at timestamptz NOT NULL DEFAULT now(),
			valid_from timestamptz,
			valid_to   timestamptz,
			PRIMARY KEY (namespace, id)
		)`,
		`CREATE INDEX IF NOT EXISTS graph_edges_from ON graph_edges (namespace, from_id)`,
		`CREATE INDEX IF NOT EXISTS graph_edges_to ON graph_edges (namespace, to_id)`,
		// Lineage. Added in place so that existing tables upgrade; the GIN
		// indexes answer the reverse lookup's containment query.
		`ALTER TABLE graph_nodes ADD COLUMN IF NOT EXISTS derived_from jsonb NOT NULL DEFAULT '[]'`,
		`ALTER TABLE graph_edges ADD COLUMN IF NOT EXISTS derived_from jsonb NOT NULL DEFAULT '[]'`,
		`CREATE INDEX IF NOT EXISTS graph_nodes_derived_from ON graph_nodes USING gin (derived_from jsonb_path_ops)`,
		`CREATE INDEX IF NOT EXISTS graph_edges_derived_from ON graph_edges USING gin (derived_from jsonb_path_ops)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

func (d *Driver) UpsertNodes(ctx context.Context, namespace string, nodes []graph.Node) error {
	if len(nodes) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, n := range nodes {
		labels := n.Labels
		if labels == nil {
			labels = []string{}
		}
		batch.Queue(`
			INSERT INTO graph_nodes (namespace, id, labels, props, created_at, derived_from)
			     VALUES ($1, $2, $3, $4, COALESCE($5, now()), $6::jsonb)
			ON CONFLICT (namespace, id) DO UPDATE
			  SET labels = EXCLUDED.labels, props = EXCLUDED.props,
			      derived_from = EXCLUDED.derived_from`,
			namespace, n.ID, labels, mustJSON(n.Props), nullTime(n.CreatedAt), refsJSON(n.DerivedFrom))
	}
	return sendBatch(ctx, d.pool, batch, len(nodes))
}

func (d *Driver) UpsertEdges(ctx context.Context, namespace string, edges []graph.Edge) error {
	if len(edges) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, e := range edges {
		batch.Queue(`
			INSERT INTO graph_edges (namespace, id, type, from_id, to_id, props, created_at, valid_from, valid_to, derived_from)
			     VALUES ($1, $2, $3, $4, $5, $6, COALESCE($7, now()), $8, $9, $10::jsonb)
			ON CONFLICT (namespace, id) DO UPDATE
			  SET type = EXCLUDED.type, from_id = EXCLUDED.from_id,
			      to_id = EXCLUDED.to_id, props = EXCLUDED.props,
			      valid_from = EXCLUDED.valid_from, valid_to = EXCLUDED.valid_to,
			      derived_from = EXCLUDED.derived_from`,
			namespace, e.ID, e.Type, e.From, e.To, mustJSON(e.Props),
			nullTime(e.CreatedAt), nullTime(e.ValidFrom), nullTime(e.ValidTo), refsJSON(e.DerivedFrom))
	}
	return sendBatch(ctx, d.pool, batch, len(edges))
}

func (d *Driver) GetNode(ctx context.Context, namespace, id string) (graph.Node, error) {
	n, ok, err := getNode(ctx, d.pool, namespace, id)
	if err != nil {
		return graph.Node{}, err
	}
	if !ok {
		return graph.Node{}, graph.ErrNotFound
	}
	return n, nil
}

func (d *Driver) Neighbors(ctx context.Context, namespace string, opts graph.NeighborOptions) ([]graph.Node, []graph.Edge, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("graph/postgres: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, ok, err := getNode(ctx, tx, namespace, opts.NodeID); err != nil {
		return nil, nil, err
	} else if !ok {
		return nil, nil, graph.ErrNotFound
	}

	edges, err := incidentEdges(ctx, tx, namespace, opts.NodeID, opts.Direction)
	if err != nil {
		return nil, nil, err
	}
	// Batch-load the candidate neighbour nodes.
	ids := make([]string, 0, len(edges))
	for _, e := range edges {
		ids = append(ids, otherEndpoint(e, opts.NodeID))
	}
	byID, err := getNodes(ctx, tx, namespace, ids)
	if err != nil {
		return nil, nil, err
	}

	typeSet := toSet(opts.EdgeTypes)
	labelSet := toSet(opts.NodeLabels)
	asOf := opts.AsOf
	if asOf.IsZero() {
		asOf = time.Now()
	}
	seen := map[string]struct{}{}
	var outNodes []graph.Node
	var outEdges []graph.Edge
	for _, e := range edges {
		if opts.Limit > 0 && uint32(len(outNodes)) >= opts.Limit {
			break
		}
		if len(typeSet) > 0 {
			if _, ok := typeSet[e.Type]; !ok {
				continue
			}
		}
		if !e.ValidAt(asOf) || !graph.EdgeInScope(e, opts.KeyPrefixes) {
			continue
		}
		neighborID := otherEndpoint(e, opts.NodeID)
		if neighborID == opts.NodeID {
			continue // self-loop: a node is not its own neighbour
		}
		n, ok := byID[neighborID]
		if !ok {
			continue
		}
		if len(labelSet) > 0 && !hasAnyLabel(n.Labels, labelSet) {
			continue
		}
		outEdges = append(outEdges, e)
		if _, dup := seen[neighborID]; !dup {
			seen[neighborID] = struct{}{}
			outNodes = append(outNodes, n)
		}
	}
	return outNodes, outEdges, tx.Commit(ctx)
}

func (d *Driver) Traverse(ctx context.Context, namespace string, opts graph.TraverseOptions) (graph.Subgraph, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return graph.Subgraph{}, fmt.Errorf("graph/postgres: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	start, ok, err := getNode(ctx, tx, namespace, opts.StartID)
	if err != nil {
		return graph.Subgraph{}, err
	}
	if !ok {
		return graph.Subgraph{}, graph.ErrNotFound
	}

	typeSet := toSet(opts.EdgeTypes)
	asOf := opts.AsOf
	if asOf.IsZero() {
		asOf = time.Now()
	}
	maxNodes := opts.MaxNodes
	if maxNodes == 0 {
		maxNodes = 1
	}

	visited := map[string]struct{}{opts.StartID: {}}
	seenEdge := map[string]struct{}{}
	sub := graph.Subgraph{Nodes: []graph.Node{start}}
	frontier := []string{opts.StartID}

	for hop := uint32(0); hop < opts.MaxDepth && len(frontier) > 0; hop++ {
		var next []string
		for _, nodeID := range frontier {
			edges, err := incidentEdges(ctx, tx, namespace, nodeID, opts.Direction)
			if err != nil {
				return graph.Subgraph{}, err
			}
			var fan uint32
			for _, e := range edges {
				if opts.FanOut > 0 && fan >= opts.FanOut {
					break // per-node work cap: bound the adjacency scan
				}
				fan++
				if len(typeSet) > 0 {
					if _, ok := typeSet[e.Type]; !ok {
						continue
					}
				}
				if !e.ValidAt(asOf) || !graph.EdgeInScope(e, opts.KeyPrefixes) {
					continue
				}
				neighborID := otherEndpoint(e, nodeID)
				if _, done := visited[neighborID]; !done {
					if uint32(len(sub.Nodes)) >= maxNodes {
						continue // node budget spent; don't add a dangling edge
					}
					n, ok, err := getNode(ctx, tx, namespace, neighborID)
					if err != nil {
						return graph.Subgraph{}, err
					}
					if !ok {
						continue
					}
					visited[neighborID] = struct{}{}
					sub.Nodes = append(sub.Nodes, n)
					next = append(next, neighborID)
				}
				if opts.MaxEdges > 0 && uint32(len(sub.Edges)) >= opts.MaxEdges {
					continue // edge result budget spent
				}
				if _, dup := seenEdge[e.ID]; !dup {
					seenEdge[e.ID] = struct{}{}
					sub.Edges = append(sub.Edges, e)
				}
			}
		}
		frontier = next
	}
	return sub, tx.Commit(ctx)
}

func (d *Driver) DeleteNode(ctx context.Context, namespace, id string, opts graph.DeleteOptions) (bool, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("graph/postgres: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	exists, err := nodeExists(ctx, tx, namespace, id)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}

	var incident, outside int
	countQ := `SELECT count(*), 0 FROM graph_edges WHERE namespace = $1 AND (from_id = $2 OR to_id = $2)`
	countArgs := []any{namespace, id}
	if len(opts.KeyPrefixes) > 0 {
		countArgs = append(countArgs, opts.KeyPrefixes)
		countQ = fmt.Sprintf(`SELECT count(*), count(*) FILTER (WHERE NOT (%s AND %s AND %s))
			FROM graph_edges WHERE namespace = $1 AND (from_id = $2 OR to_id = $2)`,
			prefixCond("id", 3), prefixCond("from_id", 3), prefixCond("to_id", 3))
	}
	if err := tx.QueryRow(ctx, countQ, countArgs...).Scan(&incident, &outside); err != nil {
		return false, fmt.Errorf("graph/postgres: count edges: %w", err)
	}
	if outside > 0 {
		return false, graph.ErrEdgesOutOfScope
	}
	if incident > 0 && !opts.Cascade {
		return false, graph.ErrEdgesExist
	}
	if incident > 0 {
		if _, err := tx.Exec(ctx,
			`DELETE FROM graph_edges WHERE namespace = $1 AND (from_id = $2 OR to_id = $2)`,
			namespace, id); err != nil {
			return false, fmt.Errorf("graph/postgres: cascade edges: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM graph_nodes WHERE namespace = $1 AND id = $2`, namespace, id); err != nil {
		return false, fmt.Errorf("graph/postgres: delete node: %w", err)
	}
	return true, tx.Commit(ctx)
}

func (d *Driver) DeleteEdge(ctx context.Context, namespace, id string, opts graph.DeleteOptions) (bool, error) {
	q := `DELETE FROM graph_edges WHERE namespace = $1 AND id = $2`
	args := []any{namespace, id}
	if len(opts.KeyPrefixes) > 0 {
		args = append(args, opts.KeyPrefixes)
		q += fmt.Sprintf(" AND %s AND %s AND %s", prefixCond("id", 3), prefixCond("from_id", 3), prefixCond("to_id", 3))
	}
	tag, err := d.pool.Exec(ctx, q, args...)
	if err != nil {
		return false, fmt.Errorf("graph/postgres: delete edge: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// --- helpers ---------------------------------------------------------------

// rowQuerier is satisfied by both *pgxpool.Pool and pgx.Tx.
type rowQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const (
	nodeColumns = `id, labels, props, created_at, derived_from`
	edgeColumns = `id, type, from_id, to_id, props, created_at, valid_from, valid_to, derived_from`
)

// scanNode reads nodeColumns.
func scanNode(row pgx.Row) (graph.Node, error) {
	var (
		n     graph.Node
		props []byte
		refs  []byte
	)
	if err := row.Scan(&n.ID, &n.Labels, &props, &n.CreatedAt, &refs); err != nil {
		return graph.Node{}, err
	}
	n.Props = unmarshalProps(props)
	var err error
	if n.DerivedFrom, err = parseRefs(refs); err != nil {
		return graph.Node{}, fmt.Errorf("node %q: %w", n.ID, err)
	}
	return n, nil
}

// scanEdge reads edgeColumns.
func scanEdge(row pgx.Row) (graph.Edge, error) {
	var (
		e         graph.Edge
		props     []byte
		refs      []byte
		validFrom *time.Time
		validTo   *time.Time
	)
	if err := row.Scan(&e.ID, &e.Type, &e.From, &e.To, &props, &e.CreatedAt, &validFrom, &validTo, &refs); err != nil {
		return graph.Edge{}, err
	}
	e.Props = unmarshalProps(props)
	if validFrom != nil {
		e.ValidFrom = *validFrom
	}
	if validTo != nil {
		e.ValidTo = *validTo
	}
	var err error
	if e.DerivedFrom, err = parseRefs(refs); err != nil {
		return graph.Edge{}, fmt.Errorf("edge %q: %w", e.ID, err)
	}
	return e, nil
}

func getNode(ctx context.Context, q rowQuerier, namespace, id string) (graph.Node, bool, error) {
	n, err := scanNode(q.QueryRow(ctx,
		`SELECT `+nodeColumns+` FROM graph_nodes WHERE namespace = $1 AND id = $2`, namespace, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return graph.Node{}, false, nil
	}
	if err != nil {
		return graph.Node{}, false, fmt.Errorf("graph/postgres: get node: %w", err)
	}
	return n, true, nil
}

func getNodes(ctx context.Context, q rowQuerier, namespace string, ids []string) (map[string]graph.Node, error) {
	out := make(map[string]graph.Node, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := q.Query(ctx,
		`SELECT `+nodeColumns+` FROM graph_nodes WHERE namespace = $1 AND id = ANY($2)`, namespace, ids)
	if err != nil {
		return nil, fmt.Errorf("graph/postgres: get nodes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, fmt.Errorf("graph/postgres: scan node: %w", err)
		}
		out[n.ID] = n
	}
	return out, rows.Err()
}

// derivedQuery builds a reverse-lineage read of table. The matches are found
// first, as a materialized set, and paged afterwards: with the cursor, order or
// limit in the same step, the planner may walk the primary key and test every
// record for the reference.
func derivedQuery(table, columns, namespace string, opts graph.DerivedOptions, extra ...func([]any) (string, []any)) (string, []any) {
	// Containment on the identifying fields only, so any version or fragment of
	// the source matches. The GIN index on derived_from can answer it.
	target := lineage.Ref{Block: opts.Ref.Block, Namespace: opts.Ref.Namespace, ID: opts.Ref.ID}
	conds := []string{"namespace = $1", "derived_from @> $2::jsonb"}
	args := []any{namespace, refsJSON([]lineage.Ref{target})}
	for _, x := range extra {
		if x == nil {
			continue
		}
		var cond string
		cond, args = x(args)
		conds = append(conds, cond)
	}
	after := ""
	if opts.StartAfter != "" {
		args = append(args, opts.StartAfter)
		after = fmt.Sprintf(` WHERE id COLLATE "C" > $%d`, len(args))
	}
	limit := ""
	if opts.Limit > 0 {
		args = append(args, int64(opts.Limit))
		limit = fmt.Sprintf(" LIMIT $%d", len(args))
	}
	return fmt.Sprintf(`
		WITH matched AS MATERIALIZED (SELECT id FROM %[1]s WHERE %[2]s),
		     page AS (SELECT id FROM matched%[3]s ORDER BY id COLLATE "C"%[4]s)
		SELECT %[5]s FROM %[1]s WHERE namespace = $1 AND id IN (SELECT id FROM page) ORDER BY id COLLATE "C"`,
		table, strings.Join(conds, " AND "), after, limit, columns), args
}

// DerivedNodes returns the nodes derived from opts.Ref, in id order.
func (d *Driver) DerivedNodes(ctx context.Context, namespace string, opts graph.DerivedOptions) ([]graph.Node, error) {
	q, args := derivedQuery("graph_nodes", nodeColumns, namespace, opts, scopeConds(opts.KeyPrefixes, "id"))
	rows, err := d.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("graph/postgres: derived nodes: %w", err)
	}
	defer rows.Close()
	var out []graph.Node
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, fmt.Errorf("graph/postgres: derived nodes: %w", err)
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// DerivedEdges returns the edges derived from opts.Ref, in id order.
func (d *Driver) DerivedEdges(ctx context.Context, namespace string, opts graph.DerivedOptions) ([]graph.Edge, error) {
	var valid func([]any) (string, []any)
	if !opts.IncludeInvalidated {
		// The same rule as Edge.ValidAt, on the same clock as the other reads.
		asOf := opts.AsOf
		if asOf.IsZero() {
			asOf = time.Now()
		}
		valid = func(args []any) (string, []any) {
			args = append(args, asOf)
			return fmt.Sprintf("(valid_from IS NULL OR valid_from <= $%[1]d) AND (valid_to IS NULL OR valid_to > $%[1]d)",
				len(args)), args
		}
	}
	q, args := derivedQuery("graph_edges", edgeColumns, namespace, opts, valid,
		scopeConds(opts.KeyPrefixes, "id", "from_id", "to_id"))
	rows, err := d.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("graph/postgres: derived edges: %w", err)
	}
	defer rows.Close()
	var out []graph.Edge
	for rows.Next() {
		e, err := scanEdge(rows)
		if err != nil {
			return nil, fmt.Errorf("graph/postgres: derived edges: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// prefixCond matches rows whose col starts with one of the prefixes in the
// text[] parameter n (KeyPrefixes).
func prefixCond(col string, n int) string {
	return fmt.Sprintf("EXISTS (SELECT 1 FROM unnest($%d::text[]) AS p(prefix) WHERE starts_with(%s, p.prefix))", n, col)
}

// scopeConds is a derivedQuery condition putting every one of cols inside
// prefixes; nil when prefixes is empty.
func scopeConds(prefixes []string, cols ...string) func([]any) (string, []any) {
	if len(prefixes) == 0 {
		return nil
	}
	return func(args []any) (string, []any) {
		args = append(args, prefixes)
		conds := make([]string, len(cols))
		for i, c := range cols {
			conds[i] = prefixCond(c, len(args))
		}
		return strings.Join(conds, " AND "), args
	}
}

func refsJSON(refs []lineage.Ref) []byte {
	if len(refs) == 0 {
		return []byte("[]")
	}
	b, _ := json.Marshal(refs) // strings only; cannot fail
	return b
}

func parseRefs(b []byte) ([]lineage.Ref, error) {
	var refs []lineage.Ref
	if err := json.Unmarshal(b, &refs); err != nil {
		return nil, fmt.Errorf("decode derived_from: %w", err)
	}
	if len(refs) == 0 {
		return nil, nil
	}
	return refs, nil
}

func nodeExists(ctx context.Context, q rowQuerier, namespace, id string) (bool, error) {
	var exists bool
	err := q.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM graph_nodes WHERE namespace = $1 AND id = $2)`,
		namespace, id).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("graph/postgres: node exists: %w", err)
	}
	return exists, nil
}

// incidentEdges returns the edges incident to nodeID in the given direction,
// ordered by id for determinism. Type filtering is applied by the caller (after
// the fan-out cap), matching the in-memory driver.
func incidentEdges(ctx context.Context, q rowQuerier, namespace, nodeID string, dir graph.Direction) ([]graph.Edge, error) {
	var pred string
	switch dir {
	case graph.DirectionOut:
		pred = "from_id = $2"
	case graph.DirectionIn:
		pred = "to_id = $2"
	default: // both
		pred = "(from_id = $2 OR to_id = $2)"
	}
	rows, err := q.Query(ctx, fmt.Sprintf(
		`SELECT %s FROM graph_edges WHERE namespace = $1 AND %s ORDER BY id`, edgeColumns, pred),
		namespace, nodeID)
	if err != nil {
		return nil, fmt.Errorf("graph/postgres: incident edges: %w", err)
	}
	defer rows.Close()
	var out []graph.Edge
	for rows.Next() {
		e, err := scanEdge(rows)
		if err != nil {
			return nil, fmt.Errorf("graph/postgres: scan edge: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func otherEndpoint(e graph.Edge, nodeID string) string {
	if e.From == nodeID {
		return e.To
	}
	return e.From
}

func toSet(vals []string) map[string]struct{} {
	if len(vals) == 0 {
		return nil
	}
	s := make(map[string]struct{}, len(vals))
	for _, v := range vals {
		s[v] = struct{}{}
	}
	return s
}

func hasAnyLabel(labels []string, want map[string]struct{}) bool {
	for _, l := range labels {
		if _, ok := want[l]; ok {
			return true
		}
	}
	return false
}

func mustJSON(m map[string]string) []byte {
	if len(m) == 0 {
		return []byte("{}")
	}
	b, _ := json.Marshal(m)
	return b
}

func unmarshalProps(b []byte) map[string]string {
	if len(b) == 0 {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil || len(m) == 0 {
		return nil
	}
	return m
}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func sendBatch(ctx context.Context, pool *pgxpool.Pool, batch *pgx.Batch, n int) error {
	br := pool.SendBatch(ctx, batch)
	for i := 0; i < n; i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("graph/postgres: upsert: %w", err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("graph/postgres: upsert close: %w", err)
	}
	return nil
}
