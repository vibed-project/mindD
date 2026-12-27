// Package pgschema runs the Postgres drivers' schema changes one process at a
// time.
//
// Each driver creates or upgrades its tables when it starts. Without a lock,
// two mindd replicas starting against one database at the same moment race:
// CREATE EXTENSION, CREATE TABLE and CREATE INDEX ... IF NOT EXISTS can each
// fail with a duplicate-key error in the catalog, and two runners can apply the
// same migration twice. Locked holds a session advisory lock, shared by every
// driver, for the whole of the change.
package pgschema

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// LockKey is the advisory lock every mindd schema change holds. It is the
// ASCII of "minddsch" as a big-endian int64, so another application's locks
// are unlikely to collide with it.
const LockKey int64 = 0x6d696e6464736368

// unlockTimeout bounds the unlock after the change, which runs even when the
// caller's context is done.
const unlockTimeout = 5 * time.Second

// DB is what a schema change runs on: one connection that holds the lock.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Locked runs fn while holding LockKey. fn gets the connection that holds the
// lock and must make every change on it, so that a pool of one connection
// cannot deadlock. Waiting for the lock ends with ctx.
func Locked(ctx context.Context, pool *pgxpool.Pool, fn func(DB) error) (err error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire a connection for the schema lock: %w", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, LockKey); err != nil {
		return fmt.Errorf("take the schema lock: %w", err)
	}
	defer func() {
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
		defer cancel()
		if _, uerr := conn.Exec(uctx, `SELECT pg_advisory_unlock($1)`, LockKey); uerr != nil {
			// A connection that may still hold the lock must not go back to
			// the pool: closing the session releases it.
			_ = conn.Conn().Close(uctx)
			err = errors.Join(err, fmt.Errorf("release the schema lock: %w", uerr))
		}
	}()
	return fn(conn)
}

// Migrate applies the embedded migrations in dir (files named
// <version>.up.sql) that schema_migrations does not record yet, in name order,
// each in its own transaction. prefix namespaces the recorded versions per
// driver ("episodic_", "lease_"); the kv driver records them bare.
func Migrate(ctx context.Context, db DB, fsys fs.FS, dir, prefix string) error {
	if _, err := db.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    text PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT now()
		)`); err != nil {
		return err
	}
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return err
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".up.sql") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)
	for _, name := range files {
		version := prefix + strings.TrimSuffix(name, ".up.sql")
		var applied bool
		if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)`, version).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}
		body, err := fs.ReadFile(fsys, path.Join(dir, name))
		if err != nil {
			return err
		}
		if err := apply(ctx, db, name, string(body), version); err != nil {
			return err
		}
	}
	return nil
}

func apply(ctx context.Context, db DB, name, body, version string) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, body); err != nil {
		return fmt.Errorf("apply %s: %w", name, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
