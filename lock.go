package sqlcache

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/database"
)

// sqlLock serializes operations for a committed acquisition.
type sqlLock struct {
	// gate serializes I/O while allowing waiters to cancel.
	gate chan struct{}
	// store retains the caller-owned DB and storage scope.
	store *Cache
	// key is the hashed logical lock name.
	key string
	// owner is unique for every acquisition.
	owner string
	// released records confirmed cleanup.
	released atomic.Bool
}

// Lock obtains the row's write lock before reading database time and granting
// ownership. An ambiguous or canceled commit returns no usable handle.
func (c *Cache) Lock(ctx context.Context, key string, ttl time.Duration) (cache.Lock, error) {
	if key == "" {
		return nil, cache.ErrInvalidLockKey
	}
	if ttl < time.Millisecond {
		return nil, cache.ErrInvalidLockTTL
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l := &sqlLock{gate: make(chan struct{}, 1), store: c, key: hashKey(key), owner: rand.Text()}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("sql cache: begin lock: %w", err)
	}
	defer rollback(tx)
	query := `INSERT INTO hypercube_cache_locks(storage_scope,lock_key,owner,expires_at_us) VALUES(?,?,'',0)`
	if c.dialect == database.MySQL {
		query += ` ON DUPLICATE KEY UPDATE lock_key=lock_key`
	} else {
		query += ` ON CONFLICT(storage_scope,lock_key) DO UPDATE SET lock_key=excluded.lock_key`
	}
	if _, err := tx.ExecContext(ctx, c.dialect.Bind(query), c.storageScope, l.key); err != nil {
		return nil, fmt.Errorf("sql cache: acquire lock row: %w", err)
	}
	_, expiry, now, err := l.readLocked(ctx, tx)
	if err != nil {
		return nil, err
	}
	if expiry > now {
		return nil, cache.ErrLockHeld
	}
	query = `UPDATE hypercube_cache_locks SET owner=?,expires_at_us=` + c.dialect.NowMicros() + ` + ? WHERE storage_scope=? AND lock_key=?`
	if _, err := tx.ExecContext(ctx, c.dialect.Bind(query), l.owner, ttlArgument(ttl), c.storageScope, l.key); err != nil {
		return nil, fmt.Errorf("sql cache: acquire ownership: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("sql cache: commit lock: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return l, nil
}

// readLocked reads ownership and then fresh database time after the caller has
// acquired the row's write lock. It never uses a pre-wait statement timestamp.
func (l *sqlLock) readLocked(ctx context.Context, tx *sql.Tx) (string, int64, int64, error) {
	c := l.store
	var owner string
	var expiry, now int64
	query := `SELECT owner,expires_at_us FROM hypercube_cache_locks WHERE storage_scope=? AND lock_key=?`
	err := tx.QueryRowContext(ctx, c.dialect.Bind(query), c.storageScope, l.key).Scan(&owner, &expiry)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, 0, cache.ErrLockLost
	}
	if err != nil {
		return "", 0, 0, fmt.Errorf("sql cache: read lock: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT `+c.dialect.NowMicros()).Scan(&now); err != nil {
		return "", 0, 0, fmt.Errorf("sql cache: lock clock: %w", err)
	}
	return owner, expiry, now, nil
}

// Renew resets a live owner's expiry from the post-lock database clock.
func (l *sqlLock) Renew(ctx context.Context, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return cache.ErrInvalidLockTTL
	}
	if l.released.Load() {
		return cache.ErrLockLost
	}
	if err := l.enter(ctx); err != nil {
		return err
	}
	defer func() { <-l.gate }()
	if l.released.Load() {
		return cache.ErrLockLost
	}
	return l.mutate(ctx, ttl, false)
}

// Release clears only this live acquisition and remembers confirmed success.
// The row is retained to preserve identity and serialize concurrent reacquisition.
func (l *sqlLock) Release(ctx context.Context) error {
	if l.released.Load() {
		return nil
	}
	if err := l.enter(ctx); err != nil {
		return err
	}
	defer func() { <-l.gate }()
	if l.released.Load() {
		return nil
	}
	if err := l.mutate(ctx, 0, true); err != nil {
		return err
	}
	l.released.Store(true)
	return nil
}

// mutate locks before checking owner and expiry, then commits one transition.
func (l *sqlLock) mutate(ctx context.Context, ttl time.Duration, release bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c := l.store
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sql cache: begin lock mutation: %w", err)
	}
	defer rollback(tx)
	query := `UPDATE hypercube_cache_locks SET lock_key=lock_key WHERE storage_scope=? AND lock_key=?`
	if _, err := tx.ExecContext(ctx, c.dialect.Bind(query), c.storageScope, l.key); err != nil {
		return fmt.Errorf("sql cache: lock ownership row: %w", err)
	}
	owner, expiry, now, err := l.readLocked(ctx, tx)
	if err != nil {
		return err
	}
	if owner != l.owner || expiry <= now {
		return cache.ErrLockLost
	}
	// Recheck live ownership in the backend write itself: an application pause
	// after readLocked must neither revive expiry nor release expired ownership.
	expiration := "0"
	args := []any{owner}
	if release {
		args[0] = ""
	} else {
		expiration = c.dialect.NowMicros() + ` + ?`
		args = append(args, ttlArgument(ttl))
	}
	query = `UPDATE hypercube_cache_locks SET owner=?,expires_at_us=` + expiration + `
 WHERE storage_scope=? AND lock_key=? AND owner=? AND expires_at_us > ` + c.dialect.NowMicros()
	args = append(args, c.storageScope, l.key, l.owner)
	result, err := tx.ExecContext(ctx, c.dialect.Bind(query), args...)
	if err != nil {
		return fmt.Errorf("sql cache: mutate lock: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sql cache: count lock mutation: %w", err)
	}
	if count == 0 {
		if release {
			return cache.ErrLockLost
		}
		// MySQL may report zero for a matched renewal that changes no value.
		// Under this transaction's write lock, only an unchanged live owner can
		// distinguish that case from the conditional write rejecting expiry.
		current, expires, appliedNow, err := l.readLocked(ctx, tx)
		if err != nil {
			return err
		}
		if current != l.owner || expires <= appliedNow {
			return cache.ErrLockLost
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sql cache: commit lock mutation: %w", err)
	}
	return nil
}

// lockMigration creates additive ownership storage with generated signed identity.
func lockMigration(d database.Dialect) string {
	columnType := "VARCHAR(64)"
	suffix := ""
	if d == database.MySQL {
		columnType = "CHAR(64) CHARACTER SET ascii COLLATE ascii_bin"
		suffix = " ENGINE=InnoDB"
	}
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS hypercube_cache_locks (
 id %s,
 storage_scope %s NOT NULL,
 lock_key %s NOT NULL,
 owner VARCHAR(64) NOT NULL,
 expires_at_us BIGINT NOT NULL,
 UNIQUE(storage_scope,lock_key)
 )%s`, generatedPrimaryKey(d), columnType, columnType, suffix)
}

// enter obtains exclusive handle access without outwaiting caller cancellation.
func (l *sqlLock) enter(ctx context.Context) error {
	select {
	case l.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-l.gate
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
