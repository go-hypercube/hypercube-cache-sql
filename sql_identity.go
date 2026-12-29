package sqlcache

import "github.com/go-hypercube/go-hypercube/database"

// generatedPrimaryKey returns the private dialect-specific signed row identity.
func generatedPrimaryKey(d database.Dialect) string {
	switch d {
	case database.Postgres:
		return "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY"
	case database.MySQL:
		return "BIGINT AUTO_INCREMENT PRIMARY KEY"
	default:
		return "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
}
