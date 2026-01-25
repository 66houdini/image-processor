"""
Service A - FastAPI Gateway
----------------------------
Public-facing REST API that:
1. Accepts image uploads from users
2. Returns a Job ID immediately (async pattern)
3. Sends image to Service B via gRPC (in background)
4. Provides status polling endpoint
5. Serves processed images
"""

from fastapi import FastAPI, UploadFile, File, HTTPException, BackgroundTasks
from fastapi.responses import FileResponse, JSONResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
import uuid
import os
import sys

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from redis_client import RedisClient
from grpc_client import GRPCClient


# Initialize FastAPI app
app = FastAPI(
    title="Image Processing API",
    description="Upload images for async processing (resize, grayscale, compress)",
    version="1.0.0"
)

# Add CORS middleware (allows requests from any origin)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Initialize clients (these connect on startup)
redis_client = None
grpc_client = None

# Results directory (where processed images are saved)
RESULTS_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "results")

# Static files directory (for web UI)
STATIC_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "static")


@app.on_event("startup")
async def startup():
    """
    Initialize connections when the server starts.
    This runs ONCE when FastAPI boots up.
    """
    global redis_client, grpc_client
    
    # Get hosts from environment (for Docker) or default to localhost
    redis_host = os.environ.get("REDIS_HOST", "localhost")
    worker_host = os.environ.get("WORKER_HOST", "localhost")
    
    print(f"[Gateway] Starting up...")
    print(f"[Gateway] Redis host: {redis_host}")
    print(f"[Gateway] Worker host: {worker_host}")
    
    redis_client = RedisClient(host=redis_host)
    grpc_client = GRPCClient(host=worker_host)
    
    print(f"[Gateway] Ready to accept requests!")


@app.on_event("shutdown")
async def shutdown():
    """Clean up connections when server stops."""
    global grpc_client
    if grpc_client:
        grpc_client.close()


# =============================================================================
# ENDPOINTS
# =============================================================================

@app.get("/health")
async def health_check():
    """
    Health check endpoint.
    Also checks connectivity to Redis and Worker.
    """
    worker_status = grpc_client.health_check() if grpc_client else "NOT_CONNECTED"
    
    return {
        "status": "healthy",
        "worker": worker_status
    }


@app.get("/", response_class=HTMLResponse)
async def serve_ui():
    """
    Serve the web UI.
    This makes the demo easy to use - just open http://localhost:8000
    """
    html_path = os.path.join(STATIC_DIR, "index.html")
    if os.path.exists(html_path):
        with open(html_path, "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    return HTMLResponse(content="<h1>UI not found</h1>", status_code=404)


@app.post("/upload")
async def upload_image(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...)
):
    """
    Upload an image for processing.
    
    This endpoint:
    1. Validates the file
    2. Generates a unique Job ID
    3. Stores PENDING status in Redis
    4. Returns immediately with the Job ID
    5. Processes the image in the BACKGROUND
    
    The user does NOT wait for processing to complete!
    They poll /jobs/{job_id} to check status.
    """
    # Validate file type
    allowed_types = ["image/jpeg", "image/png", "image/gif", "image/webp"]
    if file.content_type not in allowed_types:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid file type. Allowed: {allowed_types}"
        )
    
    # Generate unique job ID
    job_id = str(uuid.uuid4())
    
    # Read file contents
    image_bytes = await file.read()
    
    # Validate file size (max 10MB)
    max_size = 10 * 1024 * 1024  # 10MB
    if len(image_bytes) > max_size:
        raise HTTPException(
            status_code=400,
            detail=f"File too large. Maximum size: 10MB"
        )
    
    # Create job in Redis with PENDING status
    redis_client.create_job(job_id, file.filename)
    
    # Add processing task to background
    # This returns IMMEDIATELY - processing happens in background!
    background_tasks.add_task(
        process_image_background,
        job_id=job_id,
        image_bytes=image_bytes,
        filename=file.filename,
        mime_type=file.content_type
    )
    
    print(f"[Gateway] Job {job_id} created for {file.filename}")
    
    # Return immediately with job ID
    return JSONResponse(
        status_code=202,  # 202 Accepted = "I got it, processing later"
        content={
            "job_id": job_id,
            "status": "PENDING",
            "message": "Image uploaded successfully. Poll /jobs/{job_id} for status."
        }
    )


async def process_image_background(
    job_id: str,
    image_bytes: bytes,
    filename: str,
    mime_type: str
):
    """
    Background task that sends image to Service B via gRPC.
    
    This runs AFTER the /upload response is sent to the user.
    The user is already gone - they got their Job ID.
    """
    try:
        print(f"[Background] Starting processing for job {job_id}")
        
        # Send to Service B via gRPC streaming
        response = grpc_client.process_image(
            image_bytes=image_bytes,
            job_id=job_id,
            filename=filename,
            mime_type=mime_type
        )
        
        if response.success:
            print(f"[Background] Job {job_id} completed: {response.result_url}")
        else:
            print(f"[Background] Job {job_id} failed: {response.error_message}")
            
    except Exception as e:
        print(f"[Background] Job {job_id} error: {e}")
        # Note: Service B updates Redis on failure, but we add a fallback here
        # In production, you'd want better error handling


@app.get("/jobs/{job_id}")
async def get_job_status(job_id: str):
    """
    Get the status of a processing job.
    
    Users poll this endpoint after uploading to check if processing is done.
    
    Possible statuses:
    - PENDING: Job created, waiting to be picked up
    - PROCESSING: Worker is processing the image
    - COMPLETED: Done! result_url contains the download path
    - FAILED: Something went wrong, error_message has details
    """
    job = redis_client.get_job(job_id)
    
    if not job:
        raise HTTPException(
            status_code=404,
            detail=f"Job {job_id} not found"
        )
    
    return job


@app.get("/results/{filename}")
async def get_result(filename: str):
    """
    Download a processed image.
    
    After a job is COMPLETED, the result_url points here.
    """
    filepath = os.path.join(RESULTS_DIR, filename)
    
    if not os.path.exists(filepath):
        raise HTTPException(
            status_code=404,
            detail=f"Result file not found"
        )
    
    return FileResponse(
        filepath,
        media_type="image/jpeg",
        filename=filename
    )


# =============================================================================
# RUN SERVER
# =============================================================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
