package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	localDatabaseURL = "postgres://avito:avito@127.0.0.1:5432/%s?sslmode=disable"
	localKafkaBroker = "127.0.0.1:9092"
	startupTimeout   = 10 * time.Second
)

// Main runs a service with the database named after it by default.
func Main(name string) {
	logger := slog.Default().With("service", name)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, name, logger); err != nil && ctx.Err() == nil {
		logger.Error("startup failed", "error", err)
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context, name string, logger *slog.Logger) error {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		databaseURL = fmt.Sprintf(localDatabaseURL, name)
	}
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = localKafkaBroker
	}

	startupCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	db, err := pgxpool.New(startupCtx, databaseURL)
	if err != nil {
		return errors.New("invalid PostgreSQL configuration: check DATABASE_URL")
	}
	defer db.Close()

	var database string
	if err := db.QueryRow(startupCtx, "SELECT current_database()").Scan(&database); err != nil {
		return fmt.Errorf("check PostgreSQL connection: %w", err)
	}

	kafka, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return fmt.Errorf("configure Kafka client: %w", err)
	}
	defer kafka.Close()

	if err := kafka.Ping(startupCtx); err != nil {
		return fmt.Errorf("check Kafka connection: %w", err)
	}

	logger.Info("service ready", "database", database, "kafka_broker", broker)
	<-ctx.Done()
	return nil
}
