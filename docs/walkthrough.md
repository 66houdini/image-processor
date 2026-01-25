# Image Processing Pipeline - Technical Walkthrough

This document explains how the real-time image processing pipeline works, covering the architecture, data flow, and key technical decisions.

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                         CLIENT                                  │
│                    (Browser / curl)                             │
└─────────────────────────┬───────────────────────────────────────┘
                          │ HTTP/REST
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    SERVICE A (Gateway)                          │
│                        FastAPI                                  │
│                      Port 8000                                  │
│                                                                 │
│  Endpoints:                                                     │
│  • POST /upload    → Accept image, return job ID                │
│  • GET /jobs/{id}  → Return job status from Redis               │
│  • GET /results/*  → Serve processed images                     │
│  • GET /           → Serve web UI                               │
└─────────────────────────┬───────────────────────────────────────┘
                          │ gRPC (binary, streaming)
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    SERVICE B (Worker)                           │
│                      gRPC Server                                │
│                      Port 50051                                 │
│                                                                 │
│  Methods:                                                       │
│  • ProcessImage(stream) → Receive chunks, process, return URL   │
│  • HealthCheck()        → Return service status                 │
└─────────────────────────┬───────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                         REDIS                                   │
│                       Port 6379                                 │
│                                                                 │
│  Data Structure:                                                │
│  job:{uuid} → HASH { status, result_url, processing_time_ms }  │
└─────────────────────────────────────────────────────────────────┘
```

---

## Request Flow

### 1. Image Upload

```
User                    Gateway                 Worker                  Redis
  │                        │                       │                      │
  │──POST /upload──────────►                       │                      │
  │   [image bytes]        │                       │                      │
  │                        │──HSET job:xxx────────────────────────────────►
  │                        │   status=PENDING      │                      │
  │◄──202 {job_id}─────────│                       │                      │
  │                        │                       │                      │
  │   (background)         │──stream ImageChunk──►│                      │
  │                        │   [64KB chunks]       │                      │
  │                        │                       │──HSET job:xxx────────►
  │                        │                       │   status=PROCESSING  │
  │                        │                       │                      │
  │                        │                       │  [resize, grayscale] │
  │                        │                       │  [save to disk]      │
  │                        │                       │                      │
  │                        │                       │──HSET job:xxx────────►
  │                        │                       │   status=COMPLETED   │
  │                        │                       │   result_url=/...    │
  │                        │◄──ProcessResponse─────│                      │
  │                        │   success=true        │                      │
```

### 2. Status Polling

```
User                    Gateway                                    Redis
  │                        │                                         │
  │──GET /jobs/xxx─────────►                                         │
  │                        │──HGETALL job:xxx───────────────────────►│
  │                        │◄──{status, result_url, ...}─────────────│
  │◄──{status: COMPLETED}──│                                         │
  │                        │                                         │
  │──GET /results/xxx.jpg──►                                         │
  │◄──[image bytes]────────│                                         │
```

---

## Key Technical Decisions

### Why gRPC Instead of REST Between Services?

| Aspect | REST/JSON | gRPC/Protobuf |
|--------|-----------|---------------|
| Serialization | Text (JSON) | Binary (Protobuf) |
| Image transfer | Base64 encoded (+33% size) | Raw bytes |
| Type safety | Runtime validation | Compile-time contracts |
| Streaming | Not native | Built-in |

For a 1MB image:
- REST/JSON: ~1.33MB transfer (base64 overhead)
- gRPC: ~1MB transfer (raw binary)

### Why Client-Side Streaming?

We chose client-side streaming (`stream ImageChunk → ProcessResponse`) because:

1. **Memory efficiency**: 100MB image uses only ~64KB buffer at a time
2. **Early failure detection**: Server can abort mid-stream if needed
3. **Progress tracking**: Natural chunk-by-chunk progress

Alternative patterns considered:
- **Unary**: Load entire image into memory (bad for large files)
- **Bidirectional streaming**: Overkill for request-response pattern

### Why Redis Hashes?

Using `HSET` instead of `SET`:

```python
# With SET (requires JSON serialization)
redis.set("job:xxx", json.dumps({"status": "COMPLETED", "url": "..."}))

# With HSET (native key-value storage)
redis.hset("job:xxx", mapping={"status": "COMPLETED", "url": "..."})
```

Benefits of HSET:
- Atomic updates to individual fields
- No serialization overhead
- Can read single fields with `HGET`

### Why Background Tasks Instead of Celery?

For this demo, FastAPI's `BackgroundTasks` is sufficient:

```python
background_tasks.add_task(process_image_background, job_id, image_bytes, ...)
```

When to upgrade to Celery/RabbitMQ:
- Multiple workers processing jobs in parallel
- Job prioritization and scheduling
- Retry logic with exponential backoff
- Persistence across server restarts

---

## Code Structure

```
image-processor/
├── protos/
│   └── image_service.proto      # gRPC contract
│
├── generated/                    # Auto-generated (do not edit)
│   ├── image_service_pb2.py     # Message classes
│   └── image_service_pb2_grpc.py # Service stubs
│
├── service_a/                    # Gateway (FastAPI)
│   ├── main.py                  # Endpoints, background tasks
│   ├── grpc_client.py           # Chunk generator, streaming
│   └── redis_client.py          # Job creation, status retrieval
│
├── service_b/                    # Worker (gRPC Server)
│   ├── main.py                  # gRPC servicer implementation
│   ├── image_processor.py       # Pillow transformations
│   └── redis_client.py          # Status updates
│
├── static/
│   └── index.html               # Web UI
│
├── results/                      # Processed images (shared volume)
│
├── docker-compose.yml           # Container orchestration
├── Dockerfile.gateway
├── Dockerfile.worker
└── requirements.txt
```

---

## Protobuf Contract

```protobuf
service ImageProcessingService {
    // Client streams image chunks, server returns single response
    rpc ProcessImage(stream ImageChunk) returns (ProcessResponse);
    
    // Health check
    rpc HealthCheck(HealthRequest) returns (HealthResponse);
}

message ImageChunk {
    bytes data = 1;          // 64KB chunk of image data
    string job_id = 2;       // UUID for this job
    string filename = 3;     // Original filename
    string mime_type = 4;    // image/jpeg, image/png, etc.
    int32 chunk_index = 5;   // 0, 1, 2, ...
    int32 total_chunks = 6;  // Total number of chunks
    bool is_last = 7;        // True for final chunk
}

message ProcessResponse {
    bool success = 1;
    string job_id = 2;
    string result_url = 3;
    string error_message = 4;
    int64 processing_time_ms = 5;
}
```

---

## Image Processing Pipeline

The worker applies these transformations:

```python
# 1. Resize (preserve aspect ratio)
if width > max_size or height > max_size:
    ratio = min(max_size / width, max_size / height)
    image = image.resize((new_width, new_height), Image.LANCZOS)

# 2. Convert to grayscale
image = image.convert("L")

# 3. Save as compressed JPEG
image.save(output_path, "JPEG", quality=85, optimize=True)
```

---

## Docker Networking

Docker Compose creates a network where services reference each other by name:

```yaml
services:
  redis:
    # Accessible at hostname "redis"
    
  worker:
    environment:
      - REDIS_HOST=redis  # Not localhost!
    
  gateway:
    environment:
      - REDIS_HOST=redis
      - WORKER_HOST=worker  # Service B hostname
```

Container communication:
- `gateway` → `worker:50051` (gRPC)
- `gateway` → `redis:6379` (Redis)
- `worker` → `redis:6379` (Redis)

---

## Testing

### Health Check

```bash
curl http://localhost:8000/health
# {"status":"healthy","worker":"SERVING"}
```

### Upload and Poll

```python
import requests
import time

# Upload
r = requests.post('http://localhost:8000/upload', 
    files={'file': ('test.jpg', open('test.jpg', 'rb'), 'image/jpeg')})
job_id = r.json()['job_id']
print(f"Job ID: {job_id}")

# Poll until done
while True:
    r = requests.get(f'http://localhost:8000/jobs/{job_id}')
    status = r.json()['status']
    print(f"Status: {status}")
    
    if status == 'COMPLETED':
        result_url = r.json()['result_url']
        print(f"Result: http://localhost:8000{result_url}")
        break
    
    time.sleep(1)
```

---

## Potential Improvements

1. **WebSocket for real-time updates**: Push status instead of polling
2. **Job queue**: RabbitMQ/Celery for distributed processing
3. **Multiple transformations**: Resize, blur, sepia, watermark
4. **Rate limiting**: Prevent abuse
5. **Authentication**: JWT tokens for API access
6. **Monitoring**: Prometheus metrics, Grafana dashboards
7. **Cloud storage**: S3/GCS instead of local filesystem
