package db

import (
	"database/sql"
	"os"

	_ "github.com/lib/pq"
)

func Connect() (*sql.DB, error) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/cloudcommx?sslmode=disable"
	}
	conn, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	if err := conn.Ping(); err != nil {
		return nil, err
	}
	return conn, nil
}

func Migrate(database *sql.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS orders (
			id TEXT PRIMARY KEY,
			customer_name TEXT NOT NULL,
			product TEXT NOT NULL,
			quantity INT NOT NULL,
			status TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL,
			rpc_latency_ms BIGINT NOT NULL DEFAULT 0,
			event_published BOOLEAN NOT NULL DEFAULT false,
			notes TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS stock (
			product TEXT PRIMARY KEY,
			quantity INT NOT NULL DEFAULT 0,
			reserved INT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS shipments (
			id TEXT PRIMARY KEY,
			order_id TEXT NOT NULL,
			customer_name TEXT NOT NULL,
			product TEXT NOT NULL,
			quantity INT NOT NULL,
			status TEXT NOT NULL,
			dispatched_at TIMESTAMPTZ NOT NULL,
			delivered_at TIMESTAMPTZ,
			tracking_events JSONB NOT NULL DEFAULT '[]',
			eventual_consistency_delay INT NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS warehouse_state (
			id INT PRIMARY KEY DEFAULT 1,
			online BOOLEAN NOT NULL DEFAULT true,
			crash_until TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`INSERT INTO warehouse_state (id, online, crash_until) VALUES (1, true, NOW()) ON CONFLICT (id) DO NOTHING`,
		`CREATE TABLE IF NOT EXISTS event_log (
			id TEXT PRIMARY KEY,
			timestamp TIMESTAMPTZ NOT NULL,
			type TEXT NOT NULL,
			event TEXT NOT NULL,
			latency_ms BIGINT NOT NULL DEFAULT 0,
			success BOOLEAN NOT NULL,
			node_from TEXT NOT NULL,
			node_to TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS load_test_results (
			id SERIAL PRIMARY KEY,
			load_level INT NOT NULL,
			protocol TEXT NOT NULL,
			avg_latency_ms FLOAT NOT NULL,
			max_latency_ms FLOAT NOT NULL,
			min_latency_ms FLOAT NOT NULL,
			success_rate FLOAT NOT NULL,
			throughput_rps FLOAT NOT NULL,
			timestamp TIMESTAMPTZ NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS metrics (
			id INT PRIMARY KEY DEFAULT 1,
			rpc_call_count BIGINT NOT NULL DEFAULT 0,
			rpc_total_latency BIGINT NOT NULL DEFAULT 0,
			rpc_error_count BIGINT NOT NULL DEFAULT 0,
			moc_event_count BIGINT NOT NULL DEFAULT 0,
			moc_total_latency BIGINT NOT NULL DEFAULT 0,
			moc_retry_count BIGINT NOT NULL DEFAULT 0,
			moc_dlq_count BIGINT NOT NULL DEFAULT 0
		)`,
		`INSERT INTO metrics (id) VALUES (1) ON CONFLICT (id) DO NOTHING`,
	}
	for _, stmt := range stmts {
		if _, err := database.Exec(stmt); err != nil {
			return err
		}
	}
	return nil
}
