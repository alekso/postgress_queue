package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/postgress-queue/postgress-queue/internal/model"
	"github.com/postgress-queue/postgress-queue/internal/service"
	"go.uber.org/zap"
)

// TaskHandler handles HTTP requests for tasks
type TaskHandler struct {
	service *service.QueueService
	logger  *zap.Logger
}

// NewTaskHandler creates a new task handler
func NewTaskHandler(service *service.QueueService, logger *zap.Logger) *TaskHandler {
	return &TaskHandler{
		service: service,
		logger:  logger,
	}
}

// CreateTask handles a request to create a task
// @Summary Create task
// @Description Creates a new task in the queue
// @Tags tasks
// @Accept json
// @Produce json
// @Param task body model.CreateTaskRequest true "Task data"
// @Success 201 {object} model.TaskResponse
// @Failure 400 {object} map[string]string
// @Failure 500 {object} map[string]string
// @Router /api/v1/tasks [post]
func (h *TaskHandler) CreateTask(c *gin.Context) {
	var req model.CreateTaskRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.logger.Warn("invalid request body", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body", "details": err.Error()})
		return
	}

	task, err := h.service.CreateTask(c.Request.Context(), &req)
	if err != nil {
		if err.Error() == "task with deduplication_key already exists" {
			c.JSON(http.StatusConflict, gin.H{"error": "task with deduplication_key already exists"})
			return
		}
		h.logger.Error("failed to create task", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to create task"})
		return
	}

	c.JSON(http.StatusCreated, model.TaskResponse{Task: task})
}

// ClaimTask handles a request to get a task from the queue (for worker)
// @Summary Claim task from queue
// @Description Claims the highest priority task from the queue
// @Tags tasks
// @Produce json
// @Param worker_id query string false "Worker ID"
// @Success 200 {object} model.TaskResponse
// @Success 204 "No Content"
// @Failure 500 {object} map[string]string
// @Router /api/v1/tasks/claim [get]
func (h *TaskHandler) ClaimTask(c *gin.Context) {
	workerID := c.Query("worker_id")
	if workerID == "" {
		workerID = uuid.New().String() // Generate temporary ID if not specified
	}

	task, err := h.service.ClaimTask(c.Request.Context(), workerID)
	if err != nil {
		h.logger.Error("failed to claim task", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to claim task"})
		return
	}

	if task == nil {
		c.Status(http.StatusNoContent)
		return
	}

	c.JSON(http.StatusOK, model.TaskResponse{Task: task})
}

// GetTask handles a request to get a task by ID
// @Summary Get task by ID
// @Description Returns task information by its ID
// @Tags tasks
// @Produce json
// @Param id path string true "Task ID"
// @Success 200 {object} model.TaskResponse
// @Failure 404 {object} map[string]string
// @Failure 500 {object} map[string]string
// @Router /api/v1/tasks/{id} [get]
func (h *TaskHandler) GetTask(c *gin.Context) {
	idStr := c.Param("id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid task ID"})
		return
	}

	task, err := h.service.GetTask(c.Request.Context(), id)
	if err != nil {
		if err.Error() == "task not found" {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		h.logger.Error("failed to get task", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to get task"})
		return
	}

	c.JSON(http.StatusOK, model.TaskResponse{Task: task})
}

// UpdateTaskStatus handles a request to update task status
// @Summary Update task status
// @Description Updates task status (completed or failed)
// @Tags tasks
// @Accept json
// @Produce json
// @Param id path string true "Task ID"
// @Param status body model.UpdateTaskStatusRequest true "New status"
// @Success 200 {object} map[string]string
// @Failure 400 {object} map[string]string
// @Failure 404 {object} map[string]string
// @Failure 500 {object} map[string]string
// @Router /api/v1/tasks/{id} [patch]
func (h *TaskHandler) UpdateTaskStatus(c *gin.Context) {
	idStr := c.Param("id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid task ID"})
		return
	}

	var req model.UpdateTaskStatusRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.logger.Warn("invalid request body", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body", "details": err.Error()})
		return
	}

	switch req.Status {
	case model.TaskStatusCompleted:
		var result map[string]interface{}
		if req.Result != nil {
			result = req.Result
		}
		err = h.service.CompleteTask(c.Request.Context(), id, result)
	case model.TaskStatusFailed:
		errorMsg := "task failed"
		if req.ErrorMessage != nil {
			errorMsg = *req.ErrorMessage
		}
		err = h.service.FailTask(c.Request.Context(), id, errorMsg)
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid status"})
		return
	}

	if err != nil {
		if err.Error() == "task not found" {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		h.logger.Error("failed to update task status", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to update task status"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "task status updated"})
}
