package sqlcache

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/cache/cachetest"
	"github.com/go-hypercube/go-hypercube/database"
)

// lockFixture exercises independent pools and expires only fixture-owned rows.
func lockFixture(t *testing.T, first, second *Cache) cachetest.LockFixture {
	t.Helper()
	return cachetest.LockFixture{First: first, Second: second, Expire: func(key string) {
		_, err := first.db.ExecContext(t.Context(), first.dialect.Bind(`UPDATE hypercube_cache_locks SET expires_at_us=0 WHERE storage_scope=? AND lock_key=?`), first.storageScope, hashKey(key))
		must(t, err)
	}, CheckValueIsolation: func(key string) {
		must(t, first.Set(t.Context(), key, "value", time.Hour))
		must(t, first.Expire(t.Context(), key, time.Millisecond))
		must(t, first.Delete(t.Context(), key))
	}}
}

// TestCacheLocks runs conformance against SQLite with independent pools.
func TestCacheLocks(t *testing.T) {
	cachetest.RunLocks(t, func(t *testing.T) cachetest.LockFixture {
		t.Helper()
		first, _ := testCache(t)
		return lockFixture(t, first, newCache(t, openDatabase(t, firstPath(t, first))))
	})
}

// firstPath returns the SQLite file used by the fixture's main database.
func firstPath(t *testing.T, c *Cache) string {
	t.Helper()
	var seq int
	var name, path string
	must(t, c.db.QueryRowContext(t.Context(), `PRAGMA database_list`).Scan(&seq, &name, &path))
	return path
}

// TestLockSchema checks generated identity, scoped uniqueness and additive migration.
func TestLockSchema(t *testing.T) {
	c, db := testCache(t)
	must(t, c.Set(t.Context(), "value", "retained", 0))
	must(t, c.Migrate(t.Context()))
	wantValue(t, c, "value", "retained")
	assertNumericPrimaryKeys(t, db, database.SQLite, "hypercube_cache_locks")
	l, err := c.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	defer func() { must(t, l.Release(t.Context())) }()
	other := newCache(t, db, WithStorageNamespace("other"))
	h, err := other.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	must(t, h.Release(t.Context()))
}

// TestLockKeepsRowID proves takeover and renewal preserve generated identity.
func TestLockKeepsRowID(t *testing.T) {
	c, _ := testCache(t)
	l, err := c.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	id, _ := lockMetadata(t, c, "key")
	lockFixture(t, c, c).Expire("key")
	replacement, err := c.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	wantError(t, l.Release(t.Context()), cache.ErrLockLost)
	must(t, replacement.Renew(t.Context(), time.Hour))
	got, _ := lockMetadata(t, c, "key")
	if got != id {
		t.Fatalf("id changed: %d -> %d", id, got)
	}
	must(t, replacement.Release(t.Context()))
}

// lockMetadata reads identity and expiry for deterministic assertions.
func lockMetadata(t *testing.T, c *Cache, key string) (int64, int64) {
	t.Helper()
	var id, expiry int64
	must(t, c.db.QueryRowContext(t.Context(), c.dialect.Bind(`SELECT id,expires_at_us FROM hypercube_cache_locks WHERE storage_scope=? AND lock_key=?`), c.storageScope, hashKey(key)).Scan(&id, &expiry))
	return id, expiry
}

// TestLockRenewResetsTTL checks server-applied deadlines and database errors.
func TestLockRenewResetsTTL(t *testing.T) {
	c, _ := testCache(t)
	l, err := c.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	_, first := lockMetadata(t, c, "key")
	must(t, l.Renew(t.Context(), time.Hour))
	_, second := lockMetadata(t, c, "key")
	if second <= first {
		t.Fatal("renew did not reset ttl")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	wantError(t, l.Renew(ctx, time.Minute), context.Canceled)
	must(t, c.db.Close())
	if err := l.Release(t.Context()); err == nil || errors.Is(err, cache.ErrLockLost) {
		t.Fatalf("closed release = %v", err)
	}
}

// TestLockAcquisitionWait proves database time is read after the write lock.
func TestLockAcquisitionWait(t *testing.T) {
	c, _ := testCache(t)
	l, err := c.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	must(t, l.Release(t.Context()))
	tx, err := c.db.BeginTx(t.Context(), nil)
	must(t, err)
	defer rollback(tx)
	_, err = tx.ExecContext(t.Context(), `UPDATE hypercube_cache_locks SET expires_at_us=0`)
	must(t, err)
	// A canceled operation blocked behind another writer grants no handle.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h, err := c.Lock(ctx, "key", time.Minute)
	if h != nil {
		t.Fatal("canceled acquire granted ownership")
	}
	wantError(t, err, context.Canceled)
	must(t, tx.Commit())
	h, err = c.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	must(t, h.Release(t.Context()))
}

// TestLiveCacheLocks runs the full lock contract against PostgreSQL and MySQL.
func TestLiveCacheLocks(t *testing.T) {
	for _, tc := range []struct {
		env, driver string
		dialect     database.Dialect
	}{{"POSTGRES_DSN", "pgx", database.Postgres}, {"MYSQL_DSN", "mysql", database.MySQL}} {
		t.Run(tc.env, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip("set " + tc.env + " for live integration")
			}
			cachetest.RunLocks(t, func(t *testing.T) cachetest.LockFixture {
				t.Helper()
				namespace := "lock-test:" + rand.Text()
				first, err := New(openLiveDB(t, tc.driver, dsn), tc.dialect, WithStorageNamespace(namespace))
				must(t, err)
				must(t, first.Migrate(t.Context()))
				second, err := New(openLiveDB(t, tc.driver, dsn), tc.dialect, WithStorageNamespace(namespace))
				must(t, err)
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_, err := first.db.ExecContext(ctx, first.dialect.Bind(`DELETE FROM hypercube_cache_locks WHERE storage_scope=?`), first.storageScope)
					must(t, err)
				})
				return lockFixture(t, first, second)
			})
		})
	}
}

// TestLiveLockAcquisitionWait ages a blocked acquisition past its requested TTL.
// Backend process observations establish the wait; polling database time ages it.
func TestLiveLockAcquisitionWait(t *testing.T) {
	for _, tc := range []struct {
		env, driver string
		dialect     database.Dialect
	}{{"POSTGRES_DSN", "pgx", database.Postgres}, {"MYSQL_DSN", "mysql", database.MySQL}} {
		t.Run(tc.env, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip("set " + tc.env)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			db := openLiveDB(t, tc.driver, dsn)
			peerDB := openLiveDB(t, tc.driver, dsn)
			peerDB.SetMaxOpenConns(1)
			scope := "lock-wait:" + rand.Text()
			c, err := New(db, tc.dialect, WithStorageNamespace(scope))
			must(t, err)
			must(t, c.Migrate(ctx))
			peer, err := New(peerDB, tc.dialect, WithStorageNamespace(scope))
			must(t, err)
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				_, err := db.ExecContext(cleanup, c.dialect.Bind(`DELETE FROM hypercube_cache_locks WHERE storage_scope=?`), c.storageScope)
				must(t, err)
			})
			h, err := c.Lock(ctx, "key", time.Minute)
			must(t, err)
			must(t, h.Release(ctx))
			tx, err := db.BeginTx(ctx, nil)
			must(t, err)
			defer rollback(tx)
			_, err = tx.ExecContext(ctx, c.dialect.Bind(`UPDATE hypercube_cache_locks SET expires_at_us=0 WHERE storage_scope=? AND lock_key=?`), c.storageScope, hashKey("key"))
			must(t, err)
			var pid int64
			pidQuery := `SELECT pg_backend_pid()`
			if tc.dialect == database.MySQL {
				pidQuery = `SELECT CONNECTION_ID()`
			}
			must(t, peerDB.QueryRowContext(ctx, pidQuery).Scan(&pid))
			type result struct {
				handle cache.Lock
				err    error
			}
			done := make(chan result, 1)
			var wg sync.WaitGroup
			wg.Go(func() { l, err := peer.Lock(ctx, "key", 100*time.Millisecond); done <- result{l, err} })
			defer func() { cancel(); _ = tx.Rollback(); wg.Wait() }()
			observed := false
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for !observed {
				if tc.dialect == database.Postgres {
					must(t, db.QueryRowContext(ctx, `SELECT COALESCE(wait_event_type='Lock',false) FROM pg_stat_activity WHERE pid=$1`, pid).Scan(&observed))
				} else {
					var info sql.NullString
					must(t, db.QueryRowContext(ctx, `SELECT INFO FROM information_schema.PROCESSLIST WHERE ID=?`, pid).Scan(&info))
					observed = info.Valid && strings.Contains(info.String, "INSERT INTO hypercube_cache_locks")
				}
				if !observed {
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-ticker.C:
					}
				}
			}
			var begin, now int64
			must(t, db.QueryRowContext(ctx, `SELECT `+c.dialect.NowMicros()).Scan(&begin))
			for now < begin+200000 {
				must(t, db.QueryRowContext(ctx, `SELECT `+c.dialect.NowMicros()).Scan(&now))
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-ticker.C:
				}
			}
			must(t, tx.Commit())
			select {
			case got := <-done:
				must(t, got.err)
				_, expiry := lockMetadata(t, c, "key")
				if expiry < now+100000 {
					t.Fatalf("deadline %d predates post-wait grant %d", expiry, now+100000)
				}
				must(t, got.handle.Release(ctx))
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

// TestLockCanceledHandleWait returns while a renewal is waiting for a SQL writer.
func TestLockCanceledHandleWait(t *testing.T) {
	c, _ := testCache(t)
	l, err := c.Lock(t.Context(), "key", time.Minute)
	must(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := c.db.BeginTx(ctx, nil)
	must(t, err)
	_, err = tx.ExecContext(ctx, `UPDATE hypercube_cache_locks SET lock_key=lock_key`)
	must(t, err)
	var wg sync.WaitGroup
	wg.Go(func() { _ = l.Renew(ctx, time.Minute) })
	defer func() { cancel(); _ = tx.Rollback(); wg.Wait() }()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for c.db.Stats().InUse < 2 {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	done := make(chan error, 1)
	wg.Go(func() { done <- l.Release(canceled) })
	select {
	case err := <-done:
		wantError(t, err, context.Canceled)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("canceled release waited behind SQL renewal")
	}
}
