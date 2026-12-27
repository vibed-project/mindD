//go:build integration

package pgschema_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	episodicpg "github.com/vibed-project/mindD/internal/episodic/drivers/postgres"
	graphpg "github.com/vibed-project/mindD/internal/graph/drivers/postgres"
	kvpg "github.com/vibed-project/mindD/internal/kv/drivers/postgres"
	leasepg "github.com/vibed-project/mindD/internal/lease/drivers/postgres"
	"github.com/vibed-project/mindD/internal/pgschema"
	semanticpg "github.com/vibed-project/mindD/internal/semantic/drivers/postgres"
)

func startPostgres(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	c, err := tcpostgres.Run(ctx, "pgvector/pgvector:pg16",
		tcpostgres.WithDatabase("mindd_test"), tcpostgres.WithUsername("test"), tcpostgres.WithPassword("test"),
		tcpostgres.BasicWaitStrategies(), tcpostgres.WithSQLDriver("pgx"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Terminate(ctx) })
	dsn, err := c.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	return dsn
}

// TestConcurrentStartup starts every Postgres driver several times at once
// against one empty database, as replicas rolling out together do. Each start
// creates or upgrades its schema; with the lock none of them fails, and each
// migration is recorded once.
func TestConcurrentStartup(t *testing.T) {
	dsn := startPostgres(t)
	ctx := context.Background()
	const replicas = 6
	var wg sync.WaitGroup
	errs := make(chan error, replicas*5)
	for range replicas {
		wg.Go(func() {
			kv, err := kvpg.New(ctx, kvpg.Options{DSN: dsn, SweeperInterval: -1})
			if err == nil {
				_ = kv.Close()
			}
			errs <- err
		})
		wg.Go(func() {
			d, err := episodicpg.New(ctx, episodicpg.Options{DSN: dsn})
			if err == nil {
				_ = d.Close()
			}
			errs <- err
		})
		wg.Go(func() {
			d, err := leasepg.New(ctx, leasepg.Options{DSN: dsn})
			if err == nil {
				_ = d.Close()
			}
			errs <- err
		})
		wg.Go(func() {
			d, err := graphpg.New(ctx, graphpg.Options{DSN: dsn})
			if err == nil {
				_ = d.Close()
			}
			errs <- err
		})
		wg.Go(func() {
			d, err := semanticpg.New(ctx, semanticpg.Options{DSN: dsn, Namespace: "docs", Dimensions: 3})
			if err == nil {
				_ = d.Close()
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		assert.NoError(t, err)
	}

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	defer pool.Close()
	var dup int
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM (SELECT version FROM schema_migrations GROUP BY version HAVING count(*) > 1) d`).Scan(&dup))
	assert.Zero(t, dup)
	var n int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&n))
	assert.Equal(t, 9, n, "kv 1, episodic 6, lease 1, and semantic's marker for its table")
}

// TestLocked checks that the lock excludes, survives a pool of one
// connection, and is released when the callback fails.
func TestLocked(t *testing.T) {
	dsn := startPostgres(t)
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.MaxConns = 1
	var inside, most atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		wg.Go(func() {
			assert.NoError(t, pgschema.Locked(ctx, pool, func(db pgschema.DB) error {
				n := inside.Add(1)
				for {
					m := most.Load()
					if n <= m || most.CompareAndSwap(m, n) {
						break
					}
				}
				_, err := db.Exec(ctx, `SELECT pg_sleep(0.05)`)
				inside.Add(-1)
				return err
			}))
		})
	}
	wg.Wait()
	assert.EqualValues(t, 1, most.Load(), "one holder at a time")

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	err = pgschema.Locked(ctx, pool, func(pgschema.DB) error { return assert.AnError })
	assert.ErrorIs(t, err, assert.AnError)
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	require.NoError(t, pgschema.Locked(tctx, pool, func(pgschema.DB) error { return nil }), "released after a failure")
}
