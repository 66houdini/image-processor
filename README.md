# Real-Time Image Processing Pipeline

A microservice system demonstrating **gRPC streaming**, **Protobuf contracts**, **async job processing**, and **Redis status tracking**.

## 🏗️ Architecture

```
┌─────────────────┐     gRPC (binary)     ┌─────────────────┐
│   Service A     │ ──────────────────►   │   Service B     │
│   (Gateway)     │                       │   (Worker)      │
│   FastAPI :8000 │                       │   gRPC :50051   │
└────────┬────────┘                       └────────┬────────┘
         │                                         │
         │           ┌─────────────┐               │
         └──────────►│    Redis    │◄──────────────┘
                     │   :6379     │
                     └─────────────┘
```

## 🚀 Quick Start

### Option 1: Docker Compose (Recommended)
```bash
# Build and start all services
docker-compose up --build

# In another terminal, test the API
curl http://localhost:8000/health
```

### Option 2: Run Locally (Development)
```bash
# Terminal 1: Start Redis
docker run -d -p 6379:6379 redis:alpine

# Terminal 2: Start Worker (Service B)
cd service_b
python main.py

# Terminal 3: Start Gateway (Service A)
cd service_a
uvicorn main:app --reload --port 8000
```

## 📡 API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Health check (also checks worker status) |
| POST | `/upload` | Upload image → returns Job ID immediately |
| GET | `/jobs/{job_id}` | Poll job status (PENDING → PROCESSING → COMPLETED) |
| GET | `/results/{filename}` | Download processed image |

## 🧪 Test the Pipeline

### 1. Upload an image
```bash
curl -X POST -F "file=@your_image.jpg" http://localhost:8000/upload
```

Response:
```json
{
  "job_id": "abc123-...",
  "status": "PENDING",
  "message": "Image uploaded successfully. Poll /jobs/{job_id} for status."
}
```

### 2. Check status
```bash
curl http://localhost:8000/jobs/abc123-...
```

Response when processing:
```json
{"job_id": "abc123-...", "status": "PROCESSING", "updated_at": "1705962000"}
```

Response when done:
```json
{"job_id": "abc123-...", "status": "COMPLETED", "result_url": "/results/abc123-....jpg"}
```

### 3. Download result
```bash
curl http://localhost:8000/results/abc123-....jpg -o processed.jpg
```

## 🛠️ Tech Stack

| Technology | Purpose |
|------------|---------|
| **FastAPI** | REST API Gateway |
| **gRPC** | High-performance inter-service communication |
| **Protobuf** | Binary serialization / API contracts |
| **Redis** | Job status tracking |
| **Pillow** | Image processing |
| **Docker** | Containerization |

## 📁 Project Structure

```
image-processor/
├── protos/
│   └── image_service.proto      # gRPC contract definition
├── generated/                    # Auto-generated gRPC code
├── service_a/                    # FastAPI Gateway
│   ├── main.py
│   ├── grpc_client.py
│   └── redis_client.py
├── service_b/                    # gRPC Worker
│   ├── main.py
│   ├── image_processor.py
│   └── redis_client.py
├── results/                      # Processed images
├── docker-compose.yml
├── Dockerfile.gateway
├── Dockerfile.worker
└── requirements.txt
```

## 📚 Key Concepts Learned

### gRPC Streaming
- **Client-side streaming**: Client sends multiple chunks, server returns one response
- Binary protocol = 10x smaller than JSON for image data
- HTTP/2 multiplexing for efficient connections

### Protobuf
- Strict typing prevents runtime errors
- Generated code ensures client/server compatibility
- Language agnostic (same proto → Python, Go, Java, etc.)

### Async Processing
- User gets immediate response (202 Accepted)
- Heavy work happens in background
- Client polls for result

### Redis Hashes
- `HSET` stores key-value pairs per job
- Atomic updates to individual fields
- Auto-expiry for cleanup (24 hours)
