package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// PostgresStore implements Store using pure-Go pgx/v5 over standard portable SQL.
type PostgresStore struct {
	*sqlStore
}

// OpenPostgres connects to a PostgreSQL database and applies portable schema
// migrations.
func OpenPostgres(dsn string) (*PostgresStore, error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return nil, errors.New("postgres dsn is required")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	base := &sqlStore{db: db, dialect: dialectPostgres}
	if err := base.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &PostgresStore{sqlStore: base}, nil
}

// Open automatically selects PostgreSQL when dsn starts with postgres:// or
// postgresql://, and defaults to embedded SQLite WAL otherwise.
func Open(dsn string) (Store, error) {
	trimmed := strings.TrimSpace(dsn)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "postgres://") || strings.HasPrefix(lower, "postgresql://") {
		return OpenPostgres(trimmed)
	}
	return OpenSQLite(trimmed)
}
