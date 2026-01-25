# Image Processing Pipeline

A microservice demo using gRPC, Protobuf, FastAPI, Redis, and Docker.

Upload an image → get a grayscale version back.

## Quick Start

```bash
docker-compose up --build
```

Then open http://localhost:8000

## Architecture

```
Client → Gateway (FastAPI) → Worker (gRPC) → Redis
              ↑                    ↓
              └── /results ←──────┘
```

- **Gateway**: REST API, serves web UI, forwards to worker
- **Worker**: Receives image via gRPC streaming, processes with Pillow
- **Redis**: Tracks job status (PENDING → PROCESSING → COMPLETED)

## API

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/` | Web UI |
| GET | `/health` | Health check |
| POST | `/upload` | Upload image, returns job ID |
| GET | `/jobs/{id}` | Get job status |
| GET | `/results/{file}` | Download processed image |

## Example

```python
import requests

# Upload
r = requests.post('http://localhost:8000/upload', 
    files={'file': ('photo.jpg', open('photo.jpg', 'rb'), 'image/jpeg')})
job_id = r.json()['job_id']

# Check status
r = requests.get(f'http://localhost:8000/jobs/{job_id}')
print(r.json())
# {'status': 'COMPLETED', 'result_url': '/results/xxx.jpg', ...}

# Download
r = requests.get(f'http://localhost:8000/results/{job_id}.jpg')
open('processed.jpg', 'wb').write(r.content)
```

## Project Structure

```
├── protos/                 # gRPC contract
├── generated/              # Auto-generated code
├── service_a/              # Gateway (FastAPI)
├── service_b/              # Worker (gRPC + Pillow)
├── static/                 # Web UI
├── results/                # Processed images
├── docs/                   # Documentation
│   └── walkthrough.md      # Technical deep-dive
├── docker-compose.yml
└── requirements.txt
```

## Documentation

See [docs/walkthrough.md](docs/walkthrough.md) for a detailed technical explanation of:
- Architecture decisions
- Request flow diagrams
- gRPC streaming implementation
- Redis data structures
- Protobuf contract design

## Tech Stack

- **FastAPI** - REST API
- **gRPC** - Inter-service communication
- **Protobuf** - Binary serialization
- **Redis** - Job status storage
- **Pillow** - Image processing
- **Docker** - Containerization

## Development

Run locally without Docker:

```bash
# Terminal 1: Redis
docker run -p 6379:6379 redis:alpine

# Terminal 2: Worker
cd service_b && python main.py

# Terminal 3: Gateway
cd service_a && uvicorn main:app --reload
```

Regenerate gRPC code after changing `.proto`:

```bash
python -m grpc_tools.protoc -I./protos \
    --python_out=./generated \
    --grpc_python_out=./generated \
    ./protos/image_service.proto
```
