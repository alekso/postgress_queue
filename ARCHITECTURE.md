# PostgreSQL Queue Service Architecture

## Overview

The service implements a priority task queue based on PostgreSQL, following patterns from Yandex article about PostgreSQL queues.

## Components

### 1. API Server (`cmd/server`)
HTTP server providing REST API for:
- Creating tasks
- Getting task status
- Managing tasks

### 2. Worker (`cmd/worker`)
Background task processor that:
- Claims tasks from the queue
- Processes them
- Updates task status
- Schedules retry attempts for failed tasks

### 3. Migrate (`cmd/migrate`)
Utility for managing database migrations.

## Database

### `tasks` Table

Main table for storing tasks:

- `id` - Task UUID
- `type` - Task type
- `payload` - Task data (JSONB)
- `priority` - Priority (higher priority is processed earlier)
- `status` - Status: `pending`, `claimed`, `completed`, `failed`
- `scheduled_at` - Execution time
- `deduplication_key` - Deduplication key
- `partition_key` - Sharding key
- `retry_count` - Number of attempts
- `max_retries` - Maximum number of attempts

### Indexes

1. **`idx_tasks_priority_scheduled`** - Main index for priority task selection
2. **`idx_tasks_deduplication_key`** - Unique index for deduplication
3. **`idx_tasks_partition_key`** - Index for sharding
4. **`idx_tasks_type_status`** - Index for searching by type
5. **`idx_tasks_completed_at`** - Index for cleaning up old tasks
6. **`idx_tasks_retry`** - Index for retry processing

## Algorithm

### Adding a Task

1. Client sends POST request to `/api/v1/tasks`
2. Service creates a record in the `tasks` table
3. If `deduplication_key` is specified, uniqueness is checked

### Claiming a Task

1. Worker sends GET request to `/api/v1/tasks/claim`
2. Uses `SELECT FOR UPDATE SKIP LOCKED` for atomic task claiming
3. Task is selected by priority: `ORDER BY priority DESC, scheduled_at ASC, created_at ASC`
4. Task status changes to `claimed`

### Processing a Task

1. Worker gets a task from the queue
2. Task processing is executed
3. If successful - status changes to `completed`
4. If error - status changes to `failed`, `retry_count` is incremented

### Retry Mechanism

1. A separate goroutine periodically (every 30 seconds) checks failed tasks
2. For tasks with `retry_count < max_retries`, a retry is scheduled
3. Exponential backoff is used: `2^retry_count` minutes
4. Status changes back to `pending`

## Optimizations

### SELECT FOR UPDATE SKIP LOCKED

Used to avoid locks when processing tasks in parallel by multiple workers.

### Priority Queue

Tasks are processed in order:
1. Priority (descending)
2. Execution time (ascending)
3. Creation time (ascending)

### Deduplication

Unique index on `deduplication_key` prevents duplicate task creation.

### Automatic VACUUM

PostgreSQL is configured for aggressive autovacuum to fight Bloat:
- `autovacuum_naptime=120` - every 2 minutes
- `autovacuum_vacuum_scale_factor=0.1` - more aggressive cleanup
- `autovacuum_analyze_scale_factor=0.05` - more frequent statistics updates

## Scaling

### Horizontal Scaling

- Multiple worker instances can be started
- Each worker will claim tasks independently thanks to `SKIP LOCKED`
- API server can be scaled without changes

### Sharding

Prepared for sharding via `partition_key`:
- Tasks can be distributed across shards by key
- Index `idx_tasks_partition_key` optimizes queries by partitions

## Monitoring

### Metrics to Track

- Number of tasks in `pending` status
- Number of tasks in `claimed` status
- Number of failed tasks
- Task processing time
- Number of retry attempts

### Logging

All operations are logged using `zap`:
- Task creation
- Task claiming
- Task processing
- Errors
