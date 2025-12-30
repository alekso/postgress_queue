package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/postgress-queue/postgress-queue/internal/model"
	_ "github.com/lib/pq"
)

// TaskRepository provides methods for working with tasks
type TaskRepository struct {
	db *sql.DB
}

// NewTaskRepository creates a new task repository
func NewTaskRepository(db *sql.DB) *TaskRepository {
	return &TaskRepository{db: db}
}

// CreateTask creates a new task in the queue
func (r *TaskRepository) CreateTask(ctx context.Context, req *model.CreateTaskRequest) (*model.Task, error) {
	query := `
		INSERT INTO tasks (type, payload, priority, scheduled_at, deduplication_key, partition_key, max_retries)
		VALUES ($1, $2, $3, COALESCE($4, NOW()), $5, $6, COALESCE($7, 3))
		RETURNING id, type, payload, priority, status, scheduled_at, created_at, updated_at, 
		          claimed_at, completed_at, failed_at, retry_count, max_retries, error_message, 
		          result, deduplication_key, partition_key, worker_id
	`

	var task model.Task
	var scheduledAt time.Time
	var payload, result model.JSONB

	err := r.db.QueryRowContext(ctx, query,
		req.Type,
		model.JSONB(req.Payload),
		req.Priority,
		req.ScheduledAt,
		req.DeduplicationKey,
		req.PartitionKey,
		req.MaxRetries,
	).Scan(
		&task.ID,
		&task.Type,
		&payload,
		&task.Priority,
		&task.Status,
		&scheduledAt,
		&task.CreatedAt,
		&task.UpdatedAt,
		&task.ClaimedAt,
		&task.CompletedAt,
		&task.FailedAt,
		&task.RetryCount,
		&task.MaxRetries,
		&task.ErrorMessage,
		&result,
		&task.DeduplicationKey,
		&task.PartitionKey,
		&task.WorkerID,
	)

	if err != nil {
		// Check for duplicate by deduplication_key
		if err.Error() == "pq: duplicate key value violates unique constraint \"idx_tasks_deduplication_key\"" {
			return nil, fmt.Errorf("task with deduplication_key already exists")
		}
		return nil, fmt.Errorf("failed to create task: %w", err)
	}

	task.Payload = payload
	task.ScheduledAt = scheduledAt
	if result != nil {
		task.Result = &result
	}

	return &task, nil
}

// ClaimTask claims a task from the queue for processing (SELECT FOR UPDATE SKIP LOCKED)
func (r *TaskRepository) ClaimTask(ctx context.Context, workerID string) (*model.Task, error) {
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	// Use SELECT FOR UPDATE SKIP LOCKED to avoid locks
	query := `
		UPDATE tasks
		SET status = 'claimed',
		    claimed_at = NOW(),
		    worker_id = $1
		WHERE id = (
			SELECT id
			FROM tasks
			WHERE status = 'pending'
			  AND scheduled_at <= NOW()
			ORDER BY priority DESC, scheduled_at ASC, created_at ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id, type, payload, priority, status, scheduled_at, created_at, updated_at,
		          claimed_at, completed_at, failed_at, retry_count, max_retries, error_message,
		          result, deduplication_key, partition_key, worker_id
	`

	var task model.Task
	var payload, result model.JSONB
	var scheduledAt time.Time

	err = tx.QueryRowContext(ctx, query, workerID).Scan(
		&task.ID,
		&task.Type,
		&payload,
		&task.Priority,
		&task.Status,
		&scheduledAt,
		&task.CreatedAt,
		&task.UpdatedAt,
		&task.ClaimedAt,
		&task.CompletedAt,
		&task.FailedAt,
		&task.RetryCount,
		&task.MaxRetries,
		&task.ErrorMessage,
		&result,
		&task.DeduplicationKey,
		&task.PartitionKey,
		&task.WorkerID,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil // No available tasks
		}
		return nil, fmt.Errorf("failed to claim task: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	task.Payload = payload
	task.ScheduledAt = scheduledAt
	if result != nil {
		task.Result = &result
	}

	return &task, nil
}

// GetTaskByID gets a task by ID
func (r *TaskRepository) GetTaskByID(ctx context.Context, id uuid.UUID) (*model.Task, error) {
	query := `
		SELECT id, type, payload, priority, status, scheduled_at, created_at, updated_at,
		       claimed_at, completed_at, failed_at, retry_count, max_retries, error_message,
		       result, deduplication_key, partition_key, worker_id
		FROM tasks
		WHERE id = $1
	`

	var task model.Task
	var payload, result model.JSONB
	var scheduledAt time.Time

	err := r.db.QueryRowContext(ctx, query, id).Scan(
		&task.ID,
		&task.Type,
		&payload,
		&task.Priority,
		&task.Status,
		&scheduledAt,
		&task.CreatedAt,
		&task.UpdatedAt,
		&task.ClaimedAt,
		&task.CompletedAt,
		&task.FailedAt,
		&task.RetryCount,
		&task.MaxRetries,
		&task.ErrorMessage,
		&result,
		&task.DeduplicationKey,
		&task.PartitionKey,
		&task.WorkerID,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("task not found")
		}
		return nil, fmt.Errorf("failed to get task: %w", err)
	}

	task.Payload = payload
	task.ScheduledAt = scheduledAt
	if result != nil {
		task.Result = &result
	}

	return &task, nil
}

// UpdateTaskStatus updates task status
func (r *TaskRepository) UpdateTaskStatus(ctx context.Context, id uuid.UUID, status model.TaskStatus, errorMessage *string, result *model.JSONB) error {
	var query string
	var args []interface{}

	switch status {
	case model.TaskStatusCompleted:
		query = `
			UPDATE tasks
			SET status = $1,
			    completed_at = NOW(),
			    result = $2
			WHERE id = $3
		`
		args = []interface{}{status, result, id}
	case model.TaskStatusFailed:
		query = `
			UPDATE tasks
			SET status = $1,
			    failed_at = NOW(),
			    error_message = $2,
			    retry_count = retry_count + 1
			WHERE id = $3
		`
		args = []interface{}{status, errorMessage, id}
	default:
		query = `
			UPDATE tasks
			SET status = $1
			WHERE id = $2
		`
		args = []interface{}{status, id}
	}

	result_, err := r.db.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to update task status: %w", err)
	}

	rowsAffected, err := result_.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("task not found")
	}

	return nil
}

// RetryFailedTasks schedules a retry attempt for failed tasks
func (r *TaskRepository) RetryFailedTasks(ctx context.Context, maxRetries int) error {
	// Exponential backoff: 2^retry_count minutes
	query := `
		UPDATE tasks
		SET status = 'pending',
		    scheduled_at = NOW() + (INTERVAL '1 minute' * POWER(2, retry_count)),
		    failed_at = NULL,
		    error_message = NULL
		WHERE status = 'failed'
		  AND retry_count < max_retries
		  AND retry_count < $1
	`

	_, err := r.db.ExecContext(ctx, query, maxRetries)
	if err != nil {
		return fmt.Errorf("failed to retry failed tasks: %w", err)
	}

	return nil
}

