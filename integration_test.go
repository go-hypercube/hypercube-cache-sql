package sqlcache

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	"github.com/go-hypercube/go-hypercube/cache"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestLiveCache(t *testing.T) {
	for _, tc := range []struct {
		env, driver string
		dialect     database.Dialect
	}{
		{"POSTGRES_DSN", "pgx", database.Postgres}, {"MYSQL_DSN", "mysql", database.MySQL},
	} {
		t.Run(tc.env, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip("set " + tc.env + " for live integration")
			}
			liveCacheContract(t, tc.driver, dsn, tc.dialect)
		})
	}
}

func openLiveDB(t *testing.T, driver, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open(driver, dsn)
	liveMust(t, err)
	t.Cleanup(func() { liveMust(t, db.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("%s readiness: %v", driver, err)
	}
	db.SetMaxOpenConns(8)
	return db
}

// liveCacheContract exercises the cache contract against a real SQL backend.
func liveCacheContract(t *testing.T, driver, dsn string, dialect database.Dialect) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	firstDB, secondDB := openLiveDB(t, driver, dsn), openLiveDB(t, driver, dsn)
	namespace := "hc-cache:" + rand.Text()
	c, err := New(firstDB, dialect, WithStorageNamespace(namespace))
	liveMust(t, err)
	liveMust(t, c.Migrate(ctx))
	assertNumericPrimaryKeys(t, firstDB, dialect, "hypercube_cache_entries")
	liveMust(t, c.Migrate(ctx))
	peer, err := New(secondDB, dialect, WithStorageNamespace(namespace))
	liveMust(t, err)
	other, err := New(secondDB, dialect, WithStorageNamespace(namespace+":other"))
	liveMust(t, err)
	prefix := "hc-cache-test:" + rand.Text() + ":"
	keys := []string{"value", "counter", "expiring", "invalid", "missing"}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, key := range keys {
			liveMust(t, c.Delete(cleanup, prefix+key))
		}
	})
	key := prefix + "value"
	_, err = c.Get(ctx, key)
	liveError(t, err, cache.ErrNotFound)
	for _, ttl := range []time.Duration{0, time.Hour} {
		liveError(t, c.Expire(ctx, key, ttl), cache.ErrNotFound)
	}
	has, err := c.Has(ctx, key)
	liveMust(t, err)
	if has {
		t.Fatal("missing key exists")
	}
	liveMust(t, c.Delete(ctx, key))
	liveMust(t, c.Set(ctx, key, "old", time.Hour))
	liveMust(t, c.Set(ctx, key, "new", 0))
	value, err := c.Get(ctx, key)
	liveMust(t, err)
	if value != "new" {
		t.Fatalf("overwrite = %q", value)
	}
	liveError(t, c.Set(ctx, key, "bad", -time.Second), cache.ErrInvalidTTL)
	liveError(t, c.Expire(ctx, key, -time.Second), cache.ErrInvalidTTL)
	liveMust(t, c.Expire(ctx, key, time.Hour))
	liveMust(t, c.Expire(ctx, key, 0))
	liveMust(t, c.Expire(ctx, key, 0)) // Already persistent is still success.
	var ttl sql.NullInt64
	liveMust(t, firstDB.QueryRowContext(ctx, dialect.Bind("SELECT expires_at_us FROM hypercube_cache_entries WHERE storage_scope=? AND cache_key=?"), c.storageScope, hashKey(key)).Scan(&ttl))
	if ttl.Valid {
		t.Fatal("zero TTL did not persist")
	}
	persisted, err := peer.Get(ctx, key)
	liveMust(t, err)
	if persisted != "new" {
		t.Fatalf("independent pool read = %q", persisted)
	}
	_, err = other.Get(ctx, key)
	liveError(t, err, cache.ErrNotFound)
	liveMust(t, c.Set(ctx, prefix+"expiring", "value", 50*time.Millisecond))
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		_, err = c.Get(ctx, prefix+"expiring")
		if errors.Is(err, cache.ErrNotFound) {
			break
		}
		liveMust(t, err)
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("TTL did not expire")
		}
	}
	liveError(t, c.Expire(ctx, prefix+"expiring", 0), cache.ErrNotFound)
	// Expire also supports subsecond deadlines.
	liveMust(t, c.Expire(ctx, key, 50*time.Millisecond))
	for {
		_, err = c.Get(ctx, key)
		if errors.Is(err, cache.ErrNotFound) {
			break
		}
		liveMust(t, err)
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("Expire did not expire")
		}
	}
	n, err := c.Increment(ctx, prefix+"counter", 3)
	liveMust(t, err)
	if n != 3 {
		t.Fatalf("new increment = %d", n)
	}
	n, err = c.Increment(ctx, prefix+"counter", -5)
	liveMust(t, err)
	if n != -2 {
		t.Fatalf("negative increment = %d", n)
	}
	liveMust(t, c.Set(ctx, prefix+"counter", "0", 0))
	var wg sync.WaitGroup
	results := make(chan error, 16)
	for i := range 16 {
		wg.Go(func() {
			worker := c
			if i%2 == 1 {
				worker = peer
			}
			for range 10 {
				if _, err := worker.Increment(ctx, prefix+"counter", 1); err != nil {
					results <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(results)
	for err := range results {
		liveMust(t, err)
	}
	value, err = c.Get(ctx, prefix+"counter")
	liveMust(t, err)
	if value != "160" {
		t.Fatalf("concurrent counter = %q", value)
	}
	liveMust(t, c.Set(ctx, prefix+"invalid", "abc", 0))
	if _, err := c.Increment(ctx, prefix+"invalid", 1); err == nil {
		t.Fatal("noninteger increment succeeded")
	}
	liveMust(t, c.Delete(ctx, prefix+"invalid"))
	_, err = c.Get(ctx, prefix+"invalid")
	liveError(t, err, cache.ErrNotFound)
}

func liveMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func liveError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

// TestLiveCacheLocking checks expiry under row locks and server-side clocks.
func TestLiveCacheLocking(t *testing.T) {
	for _, tc := range []struct {
		env, driver string
		dialect     database.Dialect
	}{
		{"POSTGRES_DSN", "pgx", database.Postgres}, {"MYSQL_DSN", "mysql", database.MySQL},
	} {
		t.Run(tc.env, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip("set " + tc.env + " for live integration")
			}
			db, other := openLiveDB(t, tc.driver, dsn), openLiveDB(t, tc.driver, dsn)
			namespace := "hc-cache-lock:" + rand.Text()
			c, err := New(db, tc.dialect, WithStorageNamespace(namespace))
			liveMust(t, err)
			peer, err := New(other, tc.dialect, WithStorageNamespace(namespace))
			liveMust(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			liveMust(t, c.Migrate(ctx))
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, err := db.ExecContext(ctx, tc.dialect.Bind("DELETE FROM hypercube_cache_entries WHERE storage_scope=?"), c.storageScope)
				liveMust(t, err)
			})
			// MySQL must use the session time zone correctly when computing Unix time.
			if tc.dialect == database.MySQL {
				db.SetMaxOpenConns(1)
				_, err := db.ExecContext(ctx, "SET time_zone = '+03:00'")
				liveMust(t, err)
			}
			before := time.Now()
			liveMust(t, c.Set(ctx, "locked", "5", time.Hour))
			var deadline int64
			liveMust(t, db.QueryRowContext(ctx, tc.dialect.Bind("SELECT expires_at_us FROM hypercube_cache_entries WHERE storage_scope=? AND cache_key=?"), c.storageScope, hashKey("locked")).Scan(&deadline))
			if delta := time.UnixMicro(deadline).Sub(before.Add(time.Hour)); delta < -5*time.Second || delta > 5*time.Second {
				t.Fatalf("server expiry clock drift = %v", delta)
			}
			tx, err := db.BeginTx(ctx, nil)
			liveMust(t, err)
			defer rollback(tx)
			_, err = tx.ExecContext(ctx, tc.dialect.Bind("UPDATE hypercube_cache_entries SET expires_at_us=0 WHERE storage_scope=? AND cache_key=?"), c.storageScope, hashKey("locked"))
			liveMust(t, err)
			result := make(chan error, 1)
			go func() { result <- peer.Expire(ctx, "locked", time.Hour) }()
			liveMust(t, tx.Commit())
			select {
			case err := <-result:
				liveError(t, err, cache.ErrNotFound)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, err = peer.Get(ctx, "locked")
			liveError(t, err, cache.ErrNotFound)
			n, err := peer.Increment(ctx, "locked", 2)
			liveMust(t, err)
			if n != 2 {
				t.Fatalf("expired increment = %d", n)
			}
			// Cleanup must not delete expired entries from other namespaces.
			isolated, err := New(other, tc.dialect, WithStorageNamespace(namespace+":other"))
			liveMust(t, err)
			liveMust(t, isolated.Set(ctx, "expired", "1", 0))
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				liveMust(t, isolated.Delete(ctx, "expired"))
			})
			for _, scope := range []string{c.storageScope, isolated.storageScope} {
				_, err := db.ExecContext(ctx, tc.dialect.Bind("UPDATE hypercube_cache_entries SET expires_at_us=0 WHERE storage_scope=?"), scope)
				liveMust(t, err)
			}
			n, err = c.DeleteExpired(ctx)
			liveMust(t, err)
			if n != 1 {
				t.Fatalf("expired cleanup = %d", n)
			}
			n, err = isolated.DeleteExpired(ctx)
			liveMust(t, err)
			if n != 1 {
				t.Fatal("cleanup affected another namespace")
			}
		})
	}
}
