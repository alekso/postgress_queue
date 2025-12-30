# PostgreSQL Queue Service

A high-performance, priority-based task queue system built on PostgreSQL. This implementation leverages PostgreSQL's ACID guarantees, advanced indexing, and transaction isolation to provide a robust alternative to traditional message queue systems for scenarios requiring complex scheduling, deduplication, and transactional consistency.

## Concept

Traditional message queues (like RabbitMQ, Kafka, SQS) excel at high-throughput message delivery with strict ordering guarantees. However, they often fall short when you need:

- **Flexible scheduling**: Tasks that need to execute at arbitrary future times (not just delayed delivery)
- **Complex priority handling**: Multi-dimensional priority sorting beyond simple FIFO
- **Transactional guarantees**: Ensuring task creation and business logic happen atomically
- **Rich querying**: Finding tasks by various criteria, inspecting queue state, and complex filtering
- **Deduplication**: Preventing duplicate tasks based on business logic keys

This PostgreSQL-based queue addresses these needs by treating the queue as a first-class database entity. Tasks are stored as rows in a relational table, allowing you to leverage SQL's power for querying, indexing, and transactional operations while maintaining high performance through careful indexing and PostgreSQL's `SELECT FOR UPDATE SKIP LOCKED` feature.

## Key Features

### 🎯 Priority Queue
Tasks are processed based on a multi-dimensional priority system:
- **Priority level** (higher numbers processed first)
- **Scheduled time** (earlier scheduled tasks processed first)
- **Creation time** (older tasks processed first when priorities are equal)

This ensures critical tasks are handled promptly while maintaining fairness.

### 🔒 Atomic Task Claiming
Uses PostgreSQL's `SELECT FOR UPDATE SKIP LOCKED` to atomically claim tasks without blocking other workers. Multiple workers can process tasks in parallel without conflicts or race conditions.

### 🔄 Automatic Retry with Exponential Backoff
Failed tasks are automatically retried with exponential backoff (`2^retry_count` minutes). This prevents overwhelming downstream services while ensuring transient failures are eventually resolved.

### ⏰ Delayed Execution
Tasks can be scheduled for future execution with arbitrary delays. Unlike traditional queues that require separate topics or delayed exchange plugins, you can schedule any task for any future time.

### 🚫 Built-in Deduplication
Prevent duplicate tasks using a `deduplication_key`. The system maintains a unique constraint on pending tasks, automatically rejecting duplicates at the database level.

### 📊 Rich Querying and Monitoring
Since tasks are stored in a database table, you can:
- Query task status, history, and statistics using SQL
- Monitor queue depth, processing times, and failure rates
- Implement custom business logic queries
- Audit task execution history

### 🔐 ACID Guarantees
Task creation and updates are transactional. You can atomically create tasks alongside other database operations, ensuring consistency across your application state.

### 📈 Horizontal Scalability
Multiple worker instances can process tasks concurrently. The `SKIP LOCKED` mechanism ensures workers don't interfere with each other, allowing linear scaling of processing capacity.

### 🗄️ Sharding Support
Architecture is prepared for horizontal sharding via `partition_key`. Tasks can be distributed across multiple database shards while maintaining query performance through partition-aware indexes.

## Architecture

The service consists of three main components:

1. **API Server** (`cmd/server`) - REST API for task management
2. **Worker** (`cmd/worker`) - Background task processor with configurable concurrency
3. **Database** - PostgreSQL with optimized indexes and autovacuum configuration

### Task Lifecycle

```
pending → claimed → completed
              ↓
           failed → (retry) → pending
```

Tasks start in `pending` status, are atomically claimed by workers, and transition to either `completed` or `failed`. Failed tasks are automatically rescheduled for retry based on exponential backoff.

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Go 1.21+ (for local development)

### Running via Docker Compose

```bash
docker-compose up -d
```

The service will be available at:
- **API**: http://localhost:8080
- **PostgreSQL**: localhost:5434

### Environment Variables

Create a `.env` file:

```env
# Database
DB_HOST=postgres
DB_PORT=5432
DB_USER=queue_user
DB_PASSWORD=queue_password
DB_NAME=queue_db
DB_SSLMODE=disable

# Server
SERVER_HOST=0.0.0.0
SERVER_PORT=8080

# Worker
WORKER_CONCURRENCY=10
WORKER_POLL_INTERVAL=1s

# Logging
LOG_LEVEL=info
```

## API Endpoints

### Health Check

```bash
GET /health
```

### Create Task

```bash
POST /api/v1/tasks
Content-Type: application/json

{
  "type": "notification",
  "payload": {"user_id": 123, "message": "Hello"},
  "priority": 10,
  "scheduled_at": "2024-01-01T12:00:00Z",
  "deduplication_key": "unique-key-123",
  "partition_key": "user-123",
  "max_retries": 3
}
```

**Parameters:**
- `type` (required) - Task type identifier
- `payload` (required) - Task data as JSON object
- `priority` (optional, default 0) - Task priority (higher = processed earlier)
- `scheduled_at` (optional) - ISO 8601 timestamp for delayed execution
- `deduplication_key` (optional) - Unique key to prevent duplicates
- `partition_key` (optional) - Key for sharding distribution
- `max_retries` (optional, default 3) - Maximum retry attempts

### Claim Task (for worker)

```bash
GET /api/v1/tasks/claim?worker_id=worker-1
```

Returns the highest priority task from the queue or 204 No Content if no tasks are available.

### Get Task Status

```bash
GET /api/v1/tasks/:id
```

Returns complete task information including status, execution history, and results.

### Update Task Status

```bash
PATCH /api/v1/tasks/:id
Content-Type: application/json

{
  "status": "completed",
  "result": {"success": true}
}
```

or

```bash
PATCH /api/v1/tasks/:id
Content-Type: application/json

{
  "status": "failed",
  "error_message": "Task processing failed"
}
```

## Development

### Local Development

```bash
# Start only PostgreSQL
docker-compose up -d postgres

# Run migrations
go run cmd/migrate/main.go up

# Start API server
go run cmd/server/main.go

# Start worker (in a separate terminal)
go run cmd/worker/main.go
```

### Build

```bash
# Build Docker image
docker build -t postgres-queue:latest .

# Build binaries
go build -o bin/server ./cmd/server
go build -o bin/worker ./cmd/worker
go build -o bin/migrate ./cmd/migrate
```

## Project Structure

```
.
├── cmd/
│   ├── server/     # HTTP API server
│   ├── worker/      # Worker for task processing
│   └── migrate/     # Database migrations
├── internal/
│   ├── config/      # Configuration
│   ├── handler/     # HTTP handlers
│   ├── model/       # Data models
│   ├── repository/  # Database repository
│   └── service/     # Business logic
├── migrations/      # SQL migrations
├── Dockerfile
└── docker-compose.yml
```

## PostgreSQL Queue vs. Traditional Message Queues

### Advantages

#### ✅ **Flexible Scheduling**
- Schedule tasks for arbitrary future times without creating separate topics or queues
- No need for delayed exchange plugins or external schedulers
- Easy to reschedule tasks based on business logic

#### ✅ **Rich Querying**
- Query tasks using SQL: find by type, status, date ranges, custom fields
- Monitor queue metrics with standard SQL queries
- Implement complex business logic filters
- Audit and compliance reporting built-in

#### ✅ **ACID Transactions**
- Create tasks atomically with other database operations
- Ensure consistency between task creation and business state
- Rollback task creation if business logic fails

#### ✅ **Built-in Deduplication**
- Database-level unique constraints prevent duplicates
- No need for external deduplication services
- Works seamlessly with transactional operations

#### ✅ **Simplified Architecture**
- One less infrastructure component to manage
- Leverage existing PostgreSQL expertise and tooling
- Unified monitoring and backup strategy
- No need for separate queue monitoring tools

#### ✅ **Complex Priority Handling**
- Multi-dimensional priority sorting (priority + time + creation order)
- Easy to adjust priority algorithms via SQL
- Query and analyze priority distribution

#### ✅ **Operational Simplicity**
- Standard PostgreSQL backup and recovery procedures
- Familiar monitoring tools (pg_stat, pgAdmin, etc.)
- Easy to debug: inspect queue state with SQL queries
- No specialized queue administration knowledge required

### Disadvantages

#### ❌ **Lower Throughput**
- PostgreSQL may not match the raw throughput of specialized message queues
- Typically handles tens of thousands of tasks per second vs. millions for Kafka
- Transaction overhead limits peak performance

#### ❌ **Database Load**
- Queue operations add load to your primary database
- May require separate database instance for high-volume scenarios
- Risk of queue operations affecting other database workloads

#### ❌ **Bloat Management**
- High churn (many inserts/deletes) can cause table bloat
- Requires aggressive VACUUM configuration
- May need periodic maintenance windows for cleanup

#### ❌ **Limited Message Patterns**
- Not optimized for pub/sub patterns
- No built-in topic subscriptions
- Broadcasting to multiple consumers requires custom logic

#### ❌ **No Built-in Replication**
- Must rely on PostgreSQL replication (streaming, logical, etc.)
- More complex than Kafka's built-in replication
- Cross-region replication requires additional setup

#### ❌ **Transaction Isolation Complexity**
- Long-running transactions can cause lock contention
- Need careful transaction timeout configuration
- `SKIP LOCKED` helps but doesn't eliminate all contention

#### ❌ **Less Mature Ecosystem**
- Fewer ready-made integrations and plugins
- Less community knowledge and best practices
- May need to build custom tooling for specific needs

## When to Use PostgreSQL Queue

### ✅ Good Fit For:

- **Scheduled Tasks**: Jobs that need to run at specific times or after delays
- **Transactional Workflows**: Tasks that must be created atomically with business data
- **Complex Filtering**: Need to query and filter tasks by multiple criteria
- **Deduplication Requirements**: Preventing duplicate work based on business keys
- **Audit and Compliance**: Need detailed history and queryable task records
- **Moderate Throughput**: Tens of thousands of tasks per second is sufficient
- **Simplified Operations**: Want to reduce infrastructure complexity

### ❌ Not Ideal For:

- **Ultra-High Throughput**: Need millions of messages per second
- **Pub/Sub Patterns**: Broadcasting to many subscribers
- **Simple FIFO Queues**: Basic message passing without complex requirements
- **Cross-Region Messaging**: Need built-in multi-region replication
- **Stream Processing**: Real-time event streaming and processing

## Performance Considerations

### Optimizations Implemented

1. **Strategic Indexing**: Partial indexes on `status = 'pending'` to minimize index size
2. **SKIP LOCKED**: Enables parallel processing without blocking
3. **Aggressive Autovacuum**: Configured to run every 2 minutes to prevent bloat
4. **Connection Pooling**: Configurable pool sizes for optimal resource usage
5. **Transaction Timeouts**: Prevents long-running transactions from blocking operations

### Tuning Recommendations

- **Connection Pool**: Adjust `DB_MAX_OPEN_CONNS` based on worker concurrency
- **Autovacuum**: Monitor bloat and adjust `autovacuum_vacuum_scale_factor` if needed
- **Index Maintenance**: Periodically `REINDEX` to maintain query performance
- **Partitioning**: Consider table partitioning for very high volume scenarios
- **Separate Database**: Use dedicated PostgreSQL instance for queue at scale

## Future Improvements

### Planned Enhancements

- [ ] **Task Dependencies**: Support for task chains and dependencies
- [ ] **Dead Letter Queue**: Automatic routing of permanently failed tasks
- [ ] **Task Batching**: Group related tasks for batch processing
- [ ] **Rate Limiting**: Per-task-type rate limiting and throttling
- [ ] **Metrics Export**: Prometheus metrics endpoint for monitoring
- [ ] **Web UI**: Dashboard for queue monitoring and management
- [ ] **Task Templates**: Reusable task definitions with parameterization
- [ ] **Priority Queues**: Separate queues with different priority ranges
- [ ] **Task Timeouts**: Automatic timeout handling for long-running tasks
- [ ] **Distributed Tracing**: OpenTelemetry integration for task tracing

### Potential Optimizations

- [ ] **Partitioning**: Implement table partitioning by date or partition_key
- [ ] **Read Replicas**: Use read replicas for task status queries
- [ ] **Materialized Views**: Pre-computed queue statistics and metrics
- [ ] **Connection Pooling**: Advanced pooling strategies (PgBouncer integration)
- [ ] **Compression**: Compress large task payloads
- [ ] **Archival**: Automatic archival of old completed tasks

## Monitoring

### Key Metrics to Track

- **Queue Depth**: Number of pending tasks
- **Processing Rate**: Tasks processed per second
- **Failure Rate**: Percentage of failed tasks
- **Retry Rate**: Number of tasks being retried
- **Average Processing Time**: Time from claim to completion
- **Database Connections**: Active connection pool usage
- **Table Bloat**: Monitor `pg_stat_user_tables` for bloat growth

### Health Checks

- `/health` endpoint provides basic service health
- Monitor PostgreSQL connection pool exhaustion
- Track autovacuum lag and bloat growth
- Alert on high failure rates or processing delays

## License

MIT
