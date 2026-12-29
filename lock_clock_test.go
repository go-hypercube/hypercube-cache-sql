package sqlcache

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/database"
	sqlite3 "github.com/mattn/go-sqlite3"
)

// clockDriver advances the backend clock immediately before an ownership write.
type clockDriver struct {
	// Driver supplies a real SQLite backend with its controlled SQL clock.
	driver.Driver
	// clock contains backend Unix microseconds.
	clock *atomic.Int64
	// advance arms one clock change at the write boundary.
	advance *atomic.Bool
}

// Open preserves real SQLite query and transaction behavior through the wrapper.
func (d clockDriver) Open(name string) (driver.Conn, error) {
	c, err := d.Driver.Open(name)
	if err != nil {
		return nil, err
	}
	return clockConn{Conn: c, clock: d.clock, advance: d.advance}, nil
}

// clockConn intercepts ownership writes while delegating actual SQLite I/O.
type clockConn struct {
	// Conn owns the actual SQLite connection.
	driver.Conn
	// clock controls the backend clock used by julianday.
	clock *atomic.Int64
	// advance changes the clock once before an ownership update.
	advance *atomic.Bool
}

// ExecContext moves time after the preflight SELECT but before SQLite applies UPDATE.
func (c clockConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if strings.HasPrefix(query, "UPDATE hypercube_cache_locks SET owner") && c.advance.CompareAndSwap(true, false) {
		c.clock.Add(int64(30 * time.Second / time.Microsecond))
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

// QueryContext preserves real row results and database-clock evaluation.
func (c clockConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

// BeginTx preserves SQLite transaction ownership and context propagation.
func (c clockConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, options)
}

// TestLockExpiryAtWrite rejects renewal and release when ownership expires after
// the row-lock clock read but before the ownership mutation reaches the backend.
func TestLockExpiryAtWrite(t *testing.T) {
	for _, operation := range []string{"acquire", "renew", "release"} {
		t.Run(operation, func(t *testing.T) {
			var clock atomic.Int64
			clock.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())
			var advance atomic.Bool
			sqlite := &sqlite3.SQLiteDriver{ConnectHook: func(conn *sqlite3.SQLiteConn) error {
				return conn.RegisterFunc("julianday", func(string) float64 { return 2440587.5 + float64(clock.Load())/86400000000 }, false)
			}}
			name := "lock-clock-" + rand.Text()
			sql.Register(name, clockDriver{Driver: sqlite, clock: &clock, advance: &advance})
			db, err := sql.Open(name, ":memory:")
			must(t, err)
			db.SetMaxOpenConns(1)
			t.Cleanup(func() { must(t, db.Close()) })
			c, err := New(db, database.SQLite)
			must(t, err)
			must(t, c.Migrate(t.Context()))
			if operation == "acquire" {
				advance.Store(true)
			}
			l, err := c.Lock(t.Context(), "key", time.Second)
			must(t, err)
			if operation == "acquire" {
				must(t, l.Renew(t.Context(), time.Minute))
				must(t, l.Release(t.Context()))
				return
			}
			advance.Store(true)
			if operation == "release" {
				err = l.Release(t.Context())
			} else {
				err = l.Renew(t.Context(), time.Hour)
			}
			wantError(t, err, cache.ErrLockLost)
			replacement, err := c.Lock(t.Context(), "key", time.Minute)
			must(t, err)
			must(t, replacement.Release(t.Context()))
		})
	}
}
