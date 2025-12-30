package model

import (
	"database/sql/driver"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// TaskStatus represents task status
type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusClaimed   TaskStatus = "claimed"
	TaskStatusCompleted TaskStatus = "completed"
	TaskStatusFailed    TaskStatus = "failed"
)

// Task represents a task in the queue
type Task struct {
	ID               uuid.UUID   `json:"id" db:"id"`
	Type             string      `json:"type" db:"type"`
	Payload          JSONB       `json:"payload" db:"payload"`
	Priority         int         `json:"priority" db:"priority"`
	Status           TaskStatus  `json:"status" db:"status"`
	ScheduledAt      time.Time   `json:"scheduled_at" db:"scheduled_at"`
	CreatedAt        time.Time   `json:"created_at" db:"created_at"`
	UpdatedAt        time.Time   `json:"updated_at" db:"updated_at"`
	ClaimedAt        *time.Time  `json:"claimed_at,omitempty" db:"claimed_at"`
	CompletedAt      *time.Time  `json:"completed_at,omitempty" db:"completed_at"`
	FailedAt         *time.Time  `json:"failed_at,omitempty" db:"failed_at"`
	RetryCount       int         `json:"retry_count" db:"retry_count"`
	MaxRetries       int         `json:"max_retries" db:"max_retries"`
	ErrorMessage     *string     `json:"error_message,omitempty" db:"error_message"`
	Result           *JSONB      `json:"result,omitempty" db:"result"`
	DeduplicationKey *string     `json:"deduplication_key,omitempty" db:"deduplication_key"`
	PartitionKey     *string     `json:"partition_key,omitempty" db:"partition_key"`
	WorkerID         *string     `json:"worker_id,omitempty" db:"worker_id"`
}

// JSONB represents PostgreSQL JSONB type
type JSONB map[string]interface{}

// Value implements driver.Valuer for JSONB
func (j JSONB) Value() (driver.Value, error) {
	if j == nil {
		return nil, nil
	}
	return json.Marshal(j)
}

// Scan implements sql.Scanner for JSONB
func (j *JSONB) Scan(value interface{}) error {
	if value == nil {
		*j = nil
		return nil
	}

	bytes, ok := value.([]byte)
	if !ok {
		return json.Unmarshal([]byte(value.(string)), j)
	}

	return json.Unmarshal(bytes, j)
}

// CreateTaskRequest represents a request to create a task
type CreateTaskRequest struct {
	Type             string                 `json:"type" binding:"required"`
	Payload          map[string]interface{} `json:"payload" binding:"required"`
	Priority         int                    `json:"priority"`
	ScheduledAt      *time.Time             `json:"scheduled_at,omitempty"`
	DeduplicationKey *string                `json:"deduplication_key,omitempty"`
	PartitionKey     *string                `json:"partition_key,omitempty"`
	MaxRetries       *int                   `json:"max_retries,omitempty"`
}

// UpdateTaskStatusRequest represents a request to update task status
type UpdateTaskStatusRequest struct {
	Status       TaskStatus              `json:"status" binding:"required"`
	ErrorMessage *string                 `json:"error_message,omitempty"`
	Result       map[string]interface{}  `json:"result,omitempty"`
}

// TaskResponse represents a response with task information
type TaskResponse struct {
	Task *Task `json:"task"`
}

