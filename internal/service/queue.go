package service

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/postgress-queue/postgress-queue/internal/model"
	"github.com/postgress-queue/postgress-queue/internal/repository"
	"go.uber.org/zap"
)

// QueueService provides business logic for working with the queue
type QueueService struct {
	repo   *repository.TaskRepository
	logger *zap.Logger
}

// NewQueueService creates a new queue service
func NewQueueService(repo *repository.TaskRepository, logger *zap.Logger) *QueueService {
	return &QueueService{
		repo:   repo,
		logger: logger,
	}
}

// CreateTask creates a new task in the queue
func (s *QueueService) CreateTask(ctx context.Context, req *model.CreateTaskRequest) (*model.Task, error) {
	// Set default value for scheduled_at if not specified
	if req.ScheduledAt == nil {
		now := time.Now()
		req.ScheduledAt = &now
	}

	// Set default value for priority if not specified
	if req.Priority == 0 {
		req.Priority = 0 // Normal priority
	}

	task, err := s.repo.CreateTask(ctx, req)
	if err != nil {
		if err.Error() == "task with deduplication_key already exists" {
			s.logger.Warn("task with deduplication_key already exists",
				zap.String("deduplication_key", *req.DeduplicationKey),
			)
			return nil, fmt.Errorf("task with deduplication_key already exists")
		}
		s.logger.Error("failed to create task", zap.Error(err))
		return nil, fmt.Errorf("failed to create task: %w", err)
	}

	s.logger.Info("task created",
		zap.String("task_id", task.ID.String()),
		zap.String("type", task.Type),
		zap.Int("priority", task.Priority),
	)

	return task, nil
}

// ClaimTask claims a task from the queue for processing
func (s *QueueService) ClaimTask(ctx context.Context, workerID string) (*model.Task, error) {
	task, err := s.repo.ClaimTask(ctx, workerID)
	if err != nil {
		s.logger.Error("failed to claim task", zap.Error(err))
		return nil, fmt.Errorf("failed to claim task: %w", err)
	}

	if task == nil {
		return nil, nil // No available tasks
	}

	s.logger.Info("task claimed",
		zap.String("task_id", task.ID.String()),
		zap.String("type", task.Type),
		zap.String("worker_id", workerID),
	)

	return task, nil
}

// GetTask gets a task by ID
func (s *QueueService) GetTask(ctx context.Context, id uuid.UUID) (*model.Task, error) {
	task, err := s.repo.GetTaskByID(ctx, id)
	if err != nil {
		s.logger.Error("failed to get task", zap.String("task_id", id.String()), zap.Error(err))
		return nil, fmt.Errorf("failed to get task: %w", err)
	}

	return task, nil
}

// CompleteTask marks a task as completed
func (s *QueueService) CompleteTask(ctx context.Context, id uuid.UUID, result map[string]interface{}) error {
	var resultJSONB *model.JSONB
	if result != nil {
		jsonb := model.JSONB(result)
		resultJSONB = &jsonb
	}

	err := s.repo.UpdateTaskStatus(ctx, id, model.TaskStatusCompleted, nil, resultJSONB)
	if err != nil {
		s.logger.Error("failed to complete task",
			zap.String("task_id", id.String()),
			zap.Error(err),
		)
		return fmt.Errorf("failed to complete task: %w", err)
	}

	s.logger.Info("task completed",
		zap.String("task_id", id.String()),
	)

	return nil
}

// FailTask marks a task as failed
func (s *QueueService) FailTask(ctx context.Context, id uuid.UUID, errorMessage string) error {
	err := s.repo.UpdateTaskStatus(ctx, id, model.TaskStatusFailed, &errorMessage, nil)
	if err != nil {
		s.logger.Error("failed to mark task as failed",
			zap.String("task_id", id.String()),
			zap.Error(err),
		)
		return fmt.Errorf("failed to mark task as failed: %w", err)
	}

	s.logger.Info("task failed",
		zap.String("task_id", id.String()),
		zap.String("error", errorMessage),
	)

	return nil
}

// RetryFailedTasks schedules retry attempts for failed tasks
func (s *QueueService) RetryFailedTasks(ctx context.Context, maxRetries int) error {
	err := s.repo.RetryFailedTasks(ctx, maxRetries)
	if err != nil {
		s.logger.Error("failed to retry failed tasks", zap.Error(err))
		return fmt.Errorf("failed to retry failed tasks: %w", err)
	}

	s.logger.Info("retry failed tasks completed", zap.Int("max_retries", maxRetries))
	return nil
}

// TaskProcessor represents an interface for processing tasks
type TaskProcessor interface {
	ProcessTask(ctx context.Context, task *model.Task) (map[string]interface{}, error)
}

// ProcessTask processes a task using the provided processor
func (s *QueueService) ProcessTask(ctx context.Context, task *model.Task, processor TaskProcessor) error {
	result, err := processor.ProcessTask(ctx, task)
	if err != nil {
		// Try to mark task as failed
		if failErr := s.FailTask(ctx, task.ID, err.Error()); failErr != nil {
			s.logger.Error("failed to mark task as failed after processing error",
				zap.String("task_id", task.ID.String()),
				zap.Error(failErr),
			)
		}
		return err
	}

	// Mark task as completed
	if err := s.CompleteTask(ctx, task.ID, result); err != nil {
		return fmt.Errorf("failed to complete task: %w", err)
	}

	return nil
}

