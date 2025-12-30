package main

import (
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/joho/godotenv"
	"github.com/postgress-queue/postgress-queue/internal/config"
	_ "github.com/lib/pq"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Load .env file if it exists
	if err := godotenv.Load(); err != nil {
		if !os.IsNotExist(err) {
			fmt.Printf("Warning: error loading .env file: %v\n", err)
		}
	}

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	// Connect to database
	db, err := sql.Open("postgres", cfg.Database.DSN())
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer db.Close()

	// Check connection
	if err := db.Ping(); err != nil {
		return fmt.Errorf("failed to ping database: %w", err)
	}

	// Get command (up or down)
	command := "up"
	if len(os.Args) > 1 {
		command = os.Args[1]
	}

	// Get migrations path
	migrationsPath := "migrations"
	if len(os.Args) > 2 {
		migrationsPath = os.Args[2]
	}

	switch command {
	case "up":
		return runMigrations(db, migrationsPath)
	case "down":
		return rollbackMigrations(db, migrationsPath)
	default:
		return fmt.Errorf("unknown command: %s (use 'up' or 'down')", command)
	}
}

func runMigrations(db *sql.DB, migrationsPath string) error {
	// Create table for tracking migrations
	if err := createMigrationsTable(db); err != nil {
		return fmt.Errorf("failed to create migrations table: %w", err)
	}

	// Get list of migrations
	migrations, err := getMigrations(migrationsPath)
	if err != nil {
		return fmt.Errorf("failed to get migrations: %w", err)
	}

	// Get list of applied migrations
	applied, err := getAppliedMigrations(db)
	if err != nil {
		return fmt.Errorf("failed to get applied migrations: %w", err)
	}

	// Apply migrations
	for _, migration := range migrations {
		if applied[migration.Name] {
			fmt.Printf("Migration %s already applied, skipping\n", migration.Name)
			continue
		}

		fmt.Printf("Applying migration %s...\n", migration.Name)
		if err := applyMigration(db, &migration); err != nil {
			return fmt.Errorf("failed to apply migration %s: %w", migration.Name, err)
		}

		fmt.Printf("Migration %s applied successfully\n", migration.Name)
	}

	fmt.Println("All migrations applied successfully")
	return nil
}

func rollbackMigrations(db *sql.DB, migrationsPath string) error {
	// Get list of applied migrations
	applied, err := getAppliedMigrations(db)
	if err != nil {
		return fmt.Errorf("failed to get applied migrations: %w", err)
	}

	if len(applied) == 0 {
		fmt.Println("No migrations to rollback")
		return nil
	}

	// Get last applied migration
	migrations, err := getMigrations(migrationsPath)
	if err != nil {
		return fmt.Errorf("failed to get migrations: %w", err)
	}

	// Find last applied migration
	var lastMigration *Migration
	for i := len(migrations) - 1; i >= 0; i-- {
		if applied[migrations[i].Name] {
			lastMigration = &migrations[i]
			break
		}
	}

	if lastMigration == nil {
		fmt.Println("No migrations to rollback")
		return nil
	}

	fmt.Printf("Rolling back migration %s...\n", lastMigration.Name)
	if err := rollbackMigration(db, lastMigration); err != nil {
		return fmt.Errorf("failed to rollback migration %s: %w", lastMigration.Name, err)
	}

	fmt.Printf("Migration %s rolled back successfully\n", lastMigration.Name)
	return nil
}

type Migration struct {
	Name string
	Path string
	SQL  string
}

func getMigrations(migrationsPath string) ([]Migration, error) {
	var migrations []Migration

	err := filepath.WalkDir(migrationsPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() {
			return nil
		}

		if !strings.HasSuffix(path, ".sql") {
			return nil
		}

		name := filepath.Base(path)
		sql, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("failed to read migration file %s: %w", path, err)
		}

		migrations = append(migrations, Migration{
			Name: name,
			Path: path,
			SQL:  string(sql),
		})

		return nil
	})

	if err != nil {
		return nil, err
	}

	// Sort migrations by name
	sort.Slice(migrations, func(i, j int) bool {
		return migrations[i].Name < migrations[j].Name
	})

	return migrations, nil
}

func createMigrationsTable(db *sql.DB) error {
	query := `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			id SERIAL PRIMARY KEY,
			name VARCHAR(255) NOT NULL UNIQUE,
			applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
		)
	`
	_, err := db.Exec(query)
	return err
}

func getAppliedMigrations(db *sql.DB) (map[string]bool, error) {
	query := `SELECT name FROM schema_migrations`
	rows, err := db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	applied := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		applied[name] = true
	}

	return applied, rows.Err()
}

func applyMigration(db *sql.DB, migration *Migration) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Execute SQL migration
	if _, err := tx.Exec(migration.SQL); err != nil {
		return err
	}

	// Record in migrations table
	_, err = tx.Exec(`INSERT INTO schema_migrations (name) VALUES ($1)`, migration.Name)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func rollbackMigration(db *sql.DB, migration *Migration) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Remove migration record
	_, err = tx.Exec(`DELETE FROM schema_migrations WHERE name = $1`, migration.Name)
	if err != nil {
		return err
	}

	// Note: In a real application, there should be migration rollback logic here
	// For simplicity, we just remove the migration record
	// In production, SQL for rollback should be stored separately

	return tx.Commit()
}

