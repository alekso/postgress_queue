-- Function for periodic cleanup of old completed tasks
-- This function should be called via cron or task scheduler
CREATE OR REPLACE FUNCTION cleanup_old_tasks(days_to_keep INTEGER DEFAULT 7)
RETURNS INTEGER AS $$
DECLARE
    deleted_count INTEGER;
BEGIN
    DELETE FROM tasks
    WHERE status IN ('completed', 'failed')
      AND completed_at IS NOT NULL
      AND completed_at < NOW() - (days_to_keep || ' days')::INTERVAL;
    
    GET DIAGNOSTICS deleted_count = ROW_COUNT;
    RETURN deleted_count;
END;
$$ LANGUAGE plpgsql;

-- Function comment
COMMENT ON FUNCTION cleanup_old_tasks IS 'Deletes completed tasks older than specified number of days';

