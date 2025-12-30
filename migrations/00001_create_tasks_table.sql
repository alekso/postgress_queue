-- Create tasks table
CREATE TABLE IF NOT EXISTS tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    type VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    scheduled_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    claimed_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    failed_at TIMESTAMP WITH TIME ZONE,
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    error_message TEXT,
    result JSONB,
    deduplication_key VARCHAR(255),
    partition_key VARCHAR(100),
    worker_id VARCHAR(100)
);

-- Index for priority task selection (main queue query)
CREATE INDEX IF NOT EXISTS idx_tasks_priority_scheduled 
    ON tasks (priority DESC, scheduled_at ASC, created_at ASC)
    WHERE status = 'pending';

-- Index for deduplication
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_deduplication_key 
    ON tasks (deduplication_key) 
    WHERE deduplication_key IS NOT NULL AND status = 'pending';

-- Index for sharding (partition_key)
CREATE INDEX IF NOT EXISTS idx_tasks_partition_key 
    ON tasks (partition_key, status, scheduled_at)
    WHERE partition_key IS NOT NULL;

-- Index for searching by task type
CREATE INDEX IF NOT EXISTS idx_tasks_type_status 
    ON tasks (type, status, scheduled_at);

-- Index for cleaning up old completed tasks
CREATE INDEX IF NOT EXISTS idx_tasks_completed_at 
    ON tasks (completed_at)
    WHERE status IN ('completed', 'failed');

-- Index for retry processing
CREATE INDEX IF NOT EXISTS idx_tasks_retry 
    ON tasks (failed_at, retry_count, max_retries)
    WHERE status = 'failed' AND retry_count < max_retries;

-- Function for automatic updated_at update
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Trigger for automatic updated_at update
CREATE TRIGGER update_tasks_updated_at 
    BEFORE UPDATE ON tasks
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

