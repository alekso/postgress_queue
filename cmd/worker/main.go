package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/postgress-queue/postgress-queue/internal/config"
	"github.com/postgress-queue/postgress-queue/internal/model"
	"github.com/postgress-queue/postgress-queue/internal/repository"
	"github.com/postgress-queue/postgress-queue/internal/service"
	_ "github.com/lib/pq"
	"go.uber.org/zap"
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

	// Initialize logger
	logger, err := initLogger(cfg.Log.Level)
	if err != nil {
		return fmt.Errorf("failed to initialize logger: %w", err)
	}
	defer logger.Sync()

	logger.Info("starting queue worker",
		zap.Int("concurrency", cfg.Worker.Concurrency),
		zap.Duration("poll_interval", cfg.Worker.PollInterval),
	)

	// Connect to database
	db, err := sql.Open("postgres", cfg.Database.DSN())
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer db.Close()

	// Configure connection pool
	db.SetMaxOpenConns(cfg.Database.MaxOpenConns)
	db.SetMaxIdleConns(cfg.Database.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.Database.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.Database.ConnMaxIdleTime)

	// Check connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("failed to ping database: %w", err)
	}
	logger.Info("database connection established")

	// Initialize repository and service
	repo := repository.NewTaskRepository(db)
	queueService := service.NewQueueService(repo, logger)

	// Create context for graceful shutdown
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()

	// Handle signals for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	// Start worker pool
	var wg sync.WaitGroup
	workerID := fmt.Sprintf("worker-%d", os.Getpid())

	// Start goroutines for task processing
	for i := 0; i < cfg.Worker.Concurrency; i++ {
		wg.Add(1)
		go func(workerNum int) {
			defer wg.Done()
			worker(ctx, queueService, logger, fmt.Sprintf("%s-%d", workerID, workerNum), cfg.Worker.PollInterval)
		}(i)
	}

	// Start goroutine for retry tasks
	wg.Add(1)
	go func() {
		defer wg.Done()
		retryWorker(ctx, queueService, logger, 30*time.Second)
	}()

	logger.Info("worker started", zap.Int("workers", cfg.Worker.Concurrency))

	// Wait for shutdown signal
	<-sigChan
	logger.Info("received shutdown signal, stopping workers...")

	// Cancel context
	cancel()

	// Wait for all goroutines to finish
	wg.Wait()

	logger.Info("worker stopped gracefully")
	return nil
}

// worker processes tasks from the queue
func worker(ctx context.Context, queueService *service.QueueService, logger *zap.Logger, workerID string, pollInterval time.Duration) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("worker stopping", zap.String("worker_id", workerID))
			return
		case <-ticker.C:
			// Claim task from queue
			task, err := queueService.ClaimTask(ctx, workerID)
			if err != nil {
				logger.Error("failed to claim task", zap.String("worker_id", workerID), zap.Error(err))
				continue
			}

			if task == nil {
				// No available tasks, continue waiting
				continue
			}

			// Process task
			processTask(ctx, queueService, logger, workerID, task)
		}
	}
}

// processTask processes a single task
func processTask(ctx context.Context, queueService *service.QueueService, logger *zap.Logger, workerID string, task *model.Task) {
	logger.Info("processing task",
		zap.String("task_id", task.ID.String()),
		zap.String("type", task.Type),
		zap.String("worker_id", workerID),
	)

	// Create task processor
	processor := &DefaultTaskProcessor{logger: logger}

	// Process task
	err := queueService.ProcessTask(ctx, task, processor)
	if err != nil {
		logger.Error("failed to process task",
			zap.String("task_id", task.ID.String()),
			zap.Error(err),
		)
	} else {
		logger.Info("task processed successfully",
			zap.String("task_id", task.ID.String()),
		)
	}
}

// retryWorker periodically schedules retry attempts for failed tasks
func retryWorker(ctx context.Context, queueService *service.QueueService, logger *zap.Logger, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("retry worker stopping")
			return
		case <-ticker.C:
			if err := queueService.RetryFailedTasks(ctx, 10); err != nil {
				logger.Error("failed to retry failed tasks", zap.Error(err))
			}
		}
	}
}

// DefaultTaskProcessor - simple task processor for demonstration
type DefaultTaskProcessor struct {
	logger *zap.Logger
}

// ProcessTask processes a task
func (p *DefaultTaskProcessor) ProcessTask(ctx context.Context, task *model.Task) (map[string]interface{}, error) {
	p.logger.Info("executing task",
		zap.String("task_id", task.ID.String()),
		zap.String("type", task.Type),
		zap.Any("payload", task.Payload),
	)

	// Here should be the actual task processing logic
	// For demonstration, we just return a successful result
	// In a real application, there would be routing by task type here

	// Simulate processing
	time.Sleep(100 * time.Millisecond)

	result := map[string]interface{}{
		"success": true,
		"processed_at": time.Now().Unix(),
		"task_type": task.Type,
	}

	return result, nil
}

func initLogger(level string) (*zap.Logger, error) {
	var cfg zap.Config
	if level == "debug" {
		cfg = zap.NewDevelopmentConfig()
	} else {
		cfg = zap.NewProductionConfig()
	}

	zapLevel, err := zap.ParseAtomicLevel(level)
	if err == nil {
		cfg.Level = zapLevel
	}

	return cfg.Build()
}

