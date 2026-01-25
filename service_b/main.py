"""
Service B - gRPC Worker Server
------------------------------
This is the backend worker that:
1. Receives image chunks via gRPC streaming
2. Reassembles the complete image
3. Processes it (resize, grayscale, compress)
4. Updates job status in Redis
5. Returns the result URL
"""

import grpc
from concurrent import futures
import sys
import os
import io

# Add parent directory to path so we can import from 'generated'
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Import generated gRPC code
from generated import image_service_pb2
from generated import image_service_pb2_grpc

# Import our modules
from image_processor import process_image
from redis_client import RedisClient


class ImageProcessingServicer(image_service_pb2_grpc.ImageProcessingServiceServicer):
    """
    Implementation of the ImageProcessingService defined in image_service.proto.
    
    This class handles incoming gRPC requests from Service A (Gateway).
    """
    
    def __init__(self, redis_client: RedisClient, results_dir: str = "../results"):
        """
        Initialize the servicer.
        
        Args:
            redis_client: Redis client for job status updates
            results_dir: Directory to save processed images
        """
        self.redis = redis_client
        self.results_dir = results_dir
        print(f"[gRPC] ImageProcessingServicer initialized")
        print(f"[gRPC] Results will be saved to: {os.path.abspath(results_dir)}")
    
    def ProcessImage(self, request_iterator, context):
        """
        Handle streaming image upload and process it.
        
        This is a CLIENT-SIDE STREAMING RPC:
        - Client sends multiple ImageChunk messages (the stream)
        - Server returns a single ProcessResponse
        
        The magic of gRPC streaming:
        - We receive chunks one at a time via request_iterator
        - Memory efficient: we don't load entire file at once
        - Network efficient: binary protocol, no base64 encoding
        """
        print(f"\n[gRPC] === New ProcessImage request ===")
        
        # Buffer to collect all chunks
        image_buffer = io.BytesIO()
        job_id = None
        filename = None
        total_bytes = 0
        
        try:
            # Step 1: Receive all chunks from the stream
            for chunk in request_iterator:
                # First chunk contains metadata
                if job_id is None:
                    job_id = chunk.job_id
                    filename = chunk.filename
                    print(f"[gRPC] Job ID: {job_id}")
                    print(f"[gRPC] Filename: {filename}")
                    
                    # Update status to PROCESSING
                    self.redis.set_job_status(job_id, "PROCESSING")
                
                # Write chunk data to buffer
                image_buffer.write(chunk.data)
                total_bytes += len(chunk.data)
                
                # Log progress
                if chunk.is_last:
                    print(f"[gRPC] Received final chunk. Total: {total_bytes} bytes")
                else:
                    print(f"[gRPC] Received chunk {chunk.chunk_index + 1}/{chunk.total_chunks}")
            
            # Step 2: Process the image
            print(f"[gRPC] Processing image...")
            image_bytes = image_buffer.getvalue()
            
            result = process_image(
                image_bytes=image_bytes,
                job_id=job_id,
                output_dir=self.results_dir
            )
            
            # Step 3: Update Redis and return response
            if result["success"]:
                result_url = f"/results/{result['result_filename']}"
                
                self.redis.set_job_status(
                    job_id=job_id,
                    status="COMPLETED",
                    result_url=result_url,
                    processing_time_ms=result["processing_time_ms"]
                )
                
                print(f"[gRPC] SUCCESS - Result: {result_url}")
                
                return image_service_pb2.ProcessResponse(
                    success=True,
                    job_id=job_id,
                    result_url=result_url,
                    processing_time_ms=result["processing_time_ms"]
                )
            else:
                self.redis.set_job_status(
                    job_id=job_id,
                    status="FAILED",
                    error_message=result["error"]
                )
                
                print(f"[gRPC] FAILED - Error: {result['error']}")
                
                return image_service_pb2.ProcessResponse(
                    success=False,
                    job_id=job_id,
                    error_message=result["error"],
                    processing_time_ms=result["processing_time_ms"]
                )
                
        except Exception as e:
            error_msg = f"Server error: {str(e)}"
            print(f"[gRPC] ERROR: {error_msg}")
            
            if job_id:
                self.redis.set_job_status(
                    job_id=job_id,
                    status="FAILED",
                    error_message=error_msg
                )
            
            return image_service_pb2.ProcessResponse(
                success=False,
                job_id=job_id or "unknown",
                error_message=error_msg
            )
    
    def HealthCheck(self, request, context):
        """
        Simple health check endpoint.
        Returns SERVING if the worker is ready.
        """
        return image_service_pb2.HealthResponse(status="SERVING")


def serve(host: str = "0.0.0.0", port: int = 50051):
    """
    Start the gRPC server.
    
    Args:
        host: Interface to bind to (0.0.0.0 = all interfaces)
        port: Port to listen on (50051 is the gRPC convention)
    """
    # Get Redis host from environment (for Docker) or default to localhost
    redis_host = os.environ.get("REDIS_HOST", "localhost")
    
    # Initialize Redis connection
    print(f"[Worker] Connecting to Redis at {redis_host}...")
    redis_client = RedisClient(host=redis_host)
    
    # Create gRPC server with thread pool
    # max_workers=10 means up to 10 images can be processed concurrently
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    
    # Register our servicer
    image_service_pb2_grpc.add_ImageProcessingServiceServicer_to_server(
        ImageProcessingServicer(redis_client),
        server
    )
    
    # Bind to address
    address = f"{host}:{port}"
    server.add_insecure_port(address)
    
    # Start server
    server.start()
    print(f"[Worker] gRPC server started on {address}")
    print(f"[Worker] Waiting for requests...")
    
    # Keep server running until interrupted
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("\n[Worker] Shutting down...")
        server.stop(0)


if __name__ == "__main__":
    serve()
