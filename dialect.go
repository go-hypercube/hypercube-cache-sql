package sqlcache

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-hypercube/go-hypercube/database"
)

// ErrInvalidInteger means an Increment operand or result is not an int64.
var ErrInvalidInteger = errors.New("sql cache: value is not a signed 64-bit integer")

// migrationStatements returns the cache schema for the validated dialect.
func migrationStatements(d database.Dialect) []string {
	switch d {
	case database.MySQL:
		return []string{`CREATE TABLE IF NOT EXISTS hypercube_cache_entries (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
			storage_scope CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			cache_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			cache_value LONGBLOB NOT NULL,
			expires_at_us BIGINT NULL,
			UNIQUE (storage_scope, cache_key),
			INDEX hypercube_cache_expiry_idx (storage_scope, expires_at_us)
		) ENGINE=InnoDB`}
	default:
		valueType := "BLOB"
		if d == database.Postgres {
			valueType = "BYTEA"
		}
		return []string{
			fmt.Sprintf(`CREATE TABLE IF NOT EXISTS hypercube_cache_entries (
 id %s,
				storage_scope VARCHAR(64) NOT NULL,
				cache_key VARCHAR(64) NOT NULL,
				cache_value %s NOT NULL,
				expires_at_us BIGINT NULL,
				UNIQUE (storage_scope, cache_key)
			)`, generatedPrimaryKey(d), valueType),
			`CREATE INDEX IF NOT EXISTS hypercube_cache_expiry_idx
				ON hypercube_cache_entries (storage_scope, expires_at_us)`,
		}
	}
}

// Migrate creates the cache table and expiry index. It is idempotent and should
// run during deployment or startup before cache operations begin.
func (c *Cache) Migrate(ctx context.Context) error {
	for _, statement := range append(migrationStatements(c.dialect), lockMigration(c.dialect)) {
		if _, err := c.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("sql cache: migrate: %w", err)
		}
	}
	return nil
}

// upsert builds the cache insert and conflict handling statement.
func upsert(d database.Dialect, overwrite bool, expiration string) string {
	query := `INSERT INTO hypercube_cache_entries
		(storage_scope, cache_key, cache_value, expires_at_us) VALUES (?, ?, ?, ` + expiration + `)`
	if d == database.MySQL {
		if overwrite {
			// Repeated parameters avoid MySQL's deprecated VALUES() function.
			return query + ` ON DUPLICATE KEY UPDATE cache_value = ?, expires_at_us = ` + expiration
		}
		return query + ` ON DUPLICATE KEY UPDATE cache_key = cache_key`
	}
	if overwrite {
		return query + ` ON CONFLICT (storage_scope, cache_key) DO UPDATE
			SET cache_value = excluded.cache_value, expires_at_us = excluded.expires_at_us`
	}
	// A no-op UPDATE, rather than DO NOTHING, acquires the conflicting row's
	// write lock before Increment reads it. SQLite acquires its writer lock too.
	return query + ` ON CONFLICT (storage_scope, cache_key) DO UPDATE SET cache_key = excluded.cache_key`
}
