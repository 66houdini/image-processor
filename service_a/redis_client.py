"""
Redis Client for Service A (Gateway)
-------------------------------------
Handles job status creation and retrieval.
"""

import redis
import time
from typing import Optional


class RedisClient:
    """
    Wrapper around Redis for job status management.
    """
    
    def __init__(self, host: str = "localhost", port: int = 6379, db: int = 0):
        self.client = redis.Redis(
            host=host,
            port=port,
            db=db,
            decode_responses=True
        )
        self._check_connection()
    
    def _check_connection(self):
        try:
            self.client.ping()
            print(f"[Redis] Connected successfully")
        except redis.ConnectionError as e:
            print(f"[Redis] Connection failed: {e}")
            raise
    
    def create_job(self, job_id: str, filename: str):
        """
        Create a new job with PENDING status.
        Called when user uploads an image.
        """
        key = f"job:{job_id}"
        
        data = {
            "status": "PENDING",
            "original_filename": filename,
            "created_at": int(time.time()),
            "updated_at": int(time.time())
        }
        
        self.client.hset(key, mapping=data)
        self.client.expire(key, 86400)  # 24 hour expiry
        
        print(f"[Redis] Created job {job_id}")
    
    def get_job(self, job_id: str) -> Optional[dict]:
        """
        Get job status and details.
        Returns None if job doesn't exist.
        """
        key = f"job:{job_id}"
        data = self.client.hgetall(key)
        
        if not data:
            return None
        
        # Add job_id to the response
        data["job_id"] = job_id
        return data
