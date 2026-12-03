// Package config reads twelve-factor settings from the environment.
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

func String(name, fallback string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return fallback
}

// Required exits the process when a setting is missing: fail closed at startup, never at request time.
func Required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		slog.Error("missing required configuration", "name", name)
		os.Exit(2)
	}
	return v
}

func Int(name string, fallback int) int {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		slog.Error("invalid integer configuration", "name", name)
		os.Exit(2)
	}
	return n
}

func Bool(name string, fallback bool) bool {
	v := strings.ToLower(os.Getenv(name))
	switch v {
	case "":
		return fallback
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	slog.Error("invalid boolean configuration", "name", name)
	os.Exit(2)
	return false
}

func Duration(name string, fallback time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		slog.Error("invalid duration configuration", "name", name)
		os.Exit(2)
	}
	return d
}

func List(name, fallback string) []string {
	var out []string
	for _, part := range strings.Split(String(name, fallback), ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// MySQLDSN builds a DSN with the options every service needs: UTC, parsed times, and
// bounded network timeouts so a stalled database cannot pin request goroutines forever.
func MySQLDSN(prefix, database string) string {
	if dsn := os.Getenv(prefix + "_DSN"); dsn != "" {
		return dsn
	}
	return fmt.Sprintf("%s:%s@tcp(%s)/%s?parseTime=true&loc=UTC&timeout=3s&readTimeout=10s&writeTimeout=10s&multiStatements=true&interpolateParams=true",
		String("MYSQL_USER", "shortloop"), String("MYSQL_PASSWORD", "shortloop-dev"), String("MYSQL_ADDR", "127.0.0.1:3306"), database)
}
