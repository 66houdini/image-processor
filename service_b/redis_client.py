"""
Redis Client for Service B (Worker)
------------------------------------
Handles job status updates in Redis.

Job statuses: PENDING -> PROCESSING -> COMPLETED / FAILED
"""

import redis
import json
import time
from typing import Optional


class RedisClient:
    """
    Wrapper around Redis for job status management.
    Uses Redis Hashes to store job metadata.
    """
    
    def __init__(self, host: str = "localhost", port: int = 6379, db: int = 0):
        """
        Initialize Redis connection.
        
        Args:
            host: Redis server hostname (use "redis" in Docker)
            port: Redis port (default 6379)
            db: Redis database number
        """
        self.client = redis.Redis(
            host=host,
            port=port,
            db=db,
            decode_responses=True  # Return strings instead of bytes
        )
        self._check_connection()
    
    def _check_connection(self):
        """Verify Redis is reachable."""
        try:
            self.client.ping()
            print(f"[Redis] Connected successfully")
        except redis.ConnectionError as e:
            print(f"[Redis] Connection failed: {e}")
            raise
    
    def set_job_status(
        self,
        job_id: str,
        status: str,
        result_url: Optional[str] = None,
        error_message: Optional[str] = None,
        processing_time_ms: Optional[int] = None
    ):
        """
        Update job status in Redis using HSET (hash set).
        
        Redis Hash structure for job:{job_id}:
        {
            "status": "PROCESSING",
            "result_url": "/results/abc.jpg",
            "error_message": null,
            "processing_time_ms": 1234,
            "updated_at": 1705962000
        }
        """
        key = f"job:{job_id}"
        
        data = {
            "status": status,
            "updated_at": int(time.time())
        }
        
        if result_url:
            data["result_url"] = result_url
        if error_message:
            data["error_message"] = error_message
        if processing_time_ms is not None:
            data["processing_time_ms"] = processing_time_ms
        
        # HSET sets multiple hash fields at once
        self.client.hset(key, mapping=data)
        
        # Set expiry (24 hours) - jobs auto-delete after this
        self.client.expire(key, 86400)
        
        print(f"[Redis] Job {job_id} -> {status}")
    
    def get_job_status(self, job_id: str) -> Optional[dict]:
        """
        Get job status from Redis.
        
        Returns:
            dict with job data or None if not found
        """
        key = f"job:{job_id}"
        data = self.client.hgetall(key)
        
        if not data:
            return None
        
        return data
