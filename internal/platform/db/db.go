// Package db wraps database/sql for MySQL with transaction retries and embedded migrations.
package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

func Open(dsn string, maxOpen int) (*sql.DB, error) {
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	conn.SetMaxOpenConns(maxOpen)
	conn.SetMaxIdleConns(maxOpen)
	conn.SetConnMaxLifetime(5 * time.Minute)
	conn.SetConnMaxIdleTime(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		if err = conn.PingContext(ctx); err == nil {
			return conn, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("database unavailable: %w", err)
		case <-time.After(time.Second):
		}
	}
}

// Retryable reports InnoDB deadlocks and lock-wait timeouts, which are safe to retry
// because the transaction was rolled back as a whole.
func Retryable(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1213 || me.Number == 1205)
}

// IsDuplicate reports a unique-key violation.
func IsDuplicate(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1062
}

// Tx runs fn in a READ COMMITTED transaction and retries the whole function on deadlock.
// fn must not perform non-database side effects; those go through the outbox.
func Tx(ctx context.Context, conn *sql.DB, fn func(*sql.Tx) error) error {
	var err error
	for attempt := 0; attempt < 4; attempt++ {
		err = once(ctx, conn, fn)
		if err == nil || !Retryable(err) {
			return err
		}
		time.Sleep(time.Duration(5<<attempt) * time.Millisecond)
	}
	return err
}

func once(ctx context.Context, conn *sql.DB, fn func(*sql.Tx) error) (err error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Migrate applies *.sql files from fsys in lexical order exactly once, recording each in schema_migrations.
// A named lock makes concurrent replicas wait instead of racing on DDL.
func Migrate(ctx context.Context, conn *sql.DB, fsys fs.FS) error {
	c, err := conn.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	var got sql.NullInt64
	if err = c.QueryRowContext(ctx, "SELECT GET_LOCK('shortloop_migrate', 60)").Scan(&got); err != nil || got.Int64 != 1 {
		return fmt.Errorf("migration lock: %v", err)
	}
	defer c.ExecContext(context.Background(), "SELECT RELEASE_LOCK('shortloop_migrate')")
	if _, err = c.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name VARCHAR(200) PRIMARY KEY, applied_at DATETIME(6) NOT NULL)`); err != nil {
		return err
	}
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		var exists int
		if err = c.QueryRowContext(ctx, "SELECT COUNT(*) FROM schema_migrations WHERE name = ?", name).Scan(&exists); err != nil {
			return err
		}
		if exists > 0 {
			continue
		}
		body, err := fs.ReadFile(fsys, name)
		if err != nil {
			return err
		}
		for _, stmt := range strings.Split(string(body), ";\n") {
			if strings.TrimSpace(stmt) == "" {
				continue
			}
			if _, err = c.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		if _, err = c.ExecContext(ctx, "INSERT INTO schema_migrations (name, applied_at) VALUES (?, UTC_TIMESTAMP(6))", name); err != nil {
			return err
		}
		slog.Info("migration applied", "name", name)
	}
	return nil
}
