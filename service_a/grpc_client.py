"""
gRPC Client for Service A (Gateway)
------------------------------------
Connects to Service B (Worker) and streams image data for processing.

This is the CLIENT side of gRPC - we call Service B's ProcessImage method.
"""

import grpc
import sys
import os

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from generated import image_service_pb2
from generated import image_service_pb2_grpc


# Chunk size for streaming (64KB is a good balance)
CHUNK_SIZE = 64 * 1024  # 64KB


class GRPCClient:
    """
    gRPC client to communicate with Service B (Worker).
    """
    
    def __init__(self, host: str = "localhost", port: int = 50051):
        """
        Initialize gRPC channel to Service B.
        
        Args:
            host: Worker service hostname (use "worker" in Docker)
            port: Worker service port (50051)
        """
        self.address = f"{host}:{port}"
        self.channel = grpc.insecure_channel(self.address)
        self.stub = image_service_pb2_grpc.ImageProcessingServiceStub(self.channel)
        print(f"[gRPC Client] Connected to {self.address}")
    
    def _chunk_generator(self, image_bytes: bytes, job_id: str, filename: str, mime_type: str):
        """
        Generator that yields ImageChunk messages.
        
        This is the STREAMING part - we break the image into chunks
        and yield them one at a time to the gRPC call.
        
        Why a generator?
        - Memory efficient: only one chunk in memory at a time
        - Required by gRPC for client-side streaming
        """
        total_size = len(image_bytes)
        total_chunks = (total_size + CHUNK_SIZE - 1) // CHUNK_SIZE  # Ceiling division
        
        print(f"[gRPC Client] Streaming {total_size} bytes in {total_chunks} chunks")
        
        for i in range(total_chunks):
            start = i * CHUNK_SIZE
            end = min(start + CHUNK_SIZE, total_size)
            chunk_data = image_bytes[start:end]
            
            is_last = (i == total_chunks - 1)
            
            # Create ImageChunk message (defined in proto)
            chunk = image_service_pb2.ImageChunk(
                data=chunk_data,
                job_id=job_id,
                filename=filename,
                mime_type=mime_type,
                chunk_index=i,
                total_chunks=total_chunks,
                is_last=is_last
            )
            
            yield chunk
            
            if is_last:
                print(f"[gRPC Client] Sent final chunk {i + 1}/{total_chunks}")
            else:
                print(f"[gRPC Client] Sent chunk {i + 1}/{total_chunks}")
    
    def process_image(self, image_bytes: bytes, job_id: str, filename: str, mime_type: str):
        """
        Send image to Service B for processing.
        
        This is a CLIENT-SIDE STREAMING RPC:
        - We send multiple ImageChunk messages (via generator)
        - Service B returns a single ProcessResponse
        
        Args:
            image_bytes: Raw image data
            job_id: Unique job identifier
            filename: Original filename
            mime_type: MIME type (e.g., "image/jpeg")
        
        Returns:
            ProcessResponse from Service B
        """
        try:
            # Create the chunk generator
            chunks = self._chunk_generator(image_bytes, job_id, filename, mime_type)
            
            # Call the streaming RPC
            # The stub.ProcessImage accepts an iterator of chunks
            response = self.stub.ProcessImage(chunks)
            
            print(f"[gRPC Client] Response: success={response.success}")
            return response
            
        except grpc.RpcError as e:
            print(f"[gRPC Client] Error: {e.code()} - {e.details()}")
            raise
    
    def health_check(self) -> str:
        """Check if Service B is healthy."""
        try:
            request = image_service_pb2.HealthRequest()
            response = self.stub.HealthCheck(request)
            return response.status
        except grpc.RpcError:
            return "NOT_SERVING"
    
    def close(self):
        """Close the gRPC channel."""
        self.channel.close()
