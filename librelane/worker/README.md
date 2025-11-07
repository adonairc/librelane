# LibreLane Celery Worker

A Celery worker interface for asynchronous execution of LibreLane ASIC design flows.

## Overview

This package provides a production-ready Celery worker that enables:

- **Asynchronous Execution**: Run LibreLane flows in the background without blocking
- **Web Integration**: Integrate with web applications like a6hub
- **Progress Tracking**: Real-time progress updates during flow execution
- **Distributed Processing**: Scale across multiple worker nodes
- **Container Support**: Execute flows in isolated Docker containers

## Installation

### Install with worker dependencies:

```bash
# Using pip
pip install librelane[worker]

# Or with poetry
poetry install --with worker
```

### Required services:

```bash
# Redis (broker and result backend)
sudo apt-get install redis-server
redis-server

# Or using Docker
docker run -d -p 6379:6379 redis:7-alpine
```

## Quick Start

### 1. Start Worker

```bash
celery -A librelane.worker.celery_app worker --loglevel=info --queue=librelane_flows
```

### 2. Submit Task

```python
from librelane.worker.tasks import run_flow_task

# Submit flow execution
result = run_flow_task.delay(
    config_files=["config.json"],
    pdk_root="/path/to/pdk",
    pdk="sky130A"
)

# Check status
print(result.status)

# Get result (blocking)
state = result.get(timeout=86400)
print(state)
```

## Architecture

### Components

- **celery_app.py**: Celery application configuration
- **tasks.py**: Celery task definitions for flow execution
- **progress.py**: Progress tracking and callbacks
- **__init__.py**: Package exports

### Task Types

1. **run_flow_task**: Execute flow in current environment
2. **run_flow_in_container_task**: Execute flow in Docker container

## Configuration

### Environment Variables

```bash
# Celery broker (Redis)
export CELERY_BROKER_URL="redis://localhost:6379/0"

# Result backend
export CELERY_RESULT_BACKEND="redis://localhost:6379/0"

# Custom config file
export LIBRELANE_CELERY_CONFIG="/path/to/celeryconfig.py"

# Container image override
export LIBRELANE_IMAGE_OVERRIDE="ghcr.io/librelane/librelane:latest"
```

### Custom Configuration

Create `celeryconfig.py`:

```python
broker_url = 'redis://localhost:6379/0'
result_backend = 'redis://localhost:6379/0'
task_time_limit = 86400  # 24 hours
worker_prefetch_multiplier = 1
```

Load with:
```bash
export LIBRELANE_CELERY_CONFIG=/path/to/celeryconfig.py
```

## Usage Examples

### Example 1: Basic Flow

```python
from librelane.worker.tasks import run_flow_task

result = run_flow_task.delay(
    config_files=["examples/spm/config.json"],
    pdk_root="/pdk",
    pdk="sky130A",
    tag="test_run_001"
)

# Wait for completion
final_state = result.get()
print(f"GDS: {final_state['final_views']['gds']}")
```

### Example 2: Containerized Flow

```python
from librelane.worker.tasks import run_flow_in_container_task

result = run_flow_in_container_task.delay(
    config_files=["/designs/my_design/config.json"],
    pdk_root="/pdk",
    pdk="sky130A",
    docker_mounts=[
        "/designs:/designs",
        "/pdk:/pdk"
    ]
)
```

### Example 3: Progress Monitoring

```python
from celery.result import AsyncResult
import time

task = AsyncResult(task_id)

while task.status != 'SUCCESS':
    if task.status == 'PROGRESS':
        info = task.info
        print(f"Step: {info['step']}")
        print(f"Progress: {info['current']}/{info['total']}")
    time.sleep(5)

result = task.result
print("Completed!", result)
```

### Example 4: Configuration Overrides

```python
result = run_flow_task.delay(
    config_files=["config.json"],
    pdk_root="/pdk",
    pdk="sky130A",
    config_override_strings=[
        "CLOCK_PERIOD=15",
        "FP_CORE_UTIL=50"
    ]
)
```

## a6hub Integration

For web platform integration:

```python
from fastapi import FastAPI
from librelane.worker.tasks import run_flow_in_container_task

app = FastAPI()

@app.post("/api/builds/")
async def create_build(config: BuildConfig):
    result = run_flow_in_container_task.delay(
        config_files=[config.config_path],
        pdk_root=config.pdk_root,
        pdk=config.pdk
    )
    return {"task_id": result.id}

@app.get("/api/builds/{task_id}/status")
async def get_status(task_id: str):
    task = AsyncResult(task_id)
    return {"status": task.status, "info": task.info}
```

See `examples/celery_worker/a6hub_example.py` for complete implementation.

## Production Deployment

### Docker Compose

```yaml
version: '3.8'
services:
  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

  worker:
    image: ghcr.io/librelane/librelane:latest
    command: celery -A librelane.worker.celery_app worker --loglevel=info
    environment:
      - CELERY_BROKER_URL=redis://redis:6379/0
    depends_on:
      - redis
```

### Supervisor

```ini
[program:librelane-worker]
command=celery -A librelane.worker.celery_app worker --loglevel=info
directory=/opt/librelane
autostart=true
autorestart=true
```

### Scaling

Run multiple workers:

```bash
# Worker 1
celery -A librelane.worker.celery_app worker --hostname=worker1@%h

# Worker 2
celery -A librelane.worker.celery_app worker --hostname=worker2@%h
```

## Monitoring

### Flower

```bash
pip install flower
celery -A librelane.worker.celery_app flower
```

Access at `http://localhost:5555`

### Task Inspection

```python
from librelane.worker.celery_app import celery_app

inspect = celery_app.control.inspect()

# Active tasks
print(inspect.active())

# Worker stats
print(inspect.stats())
```

## API Reference

### run_flow_task

Execute a LibreLane flow.

**Parameters:**
- `config_files` (List[str]): Configuration file paths
- `pdk_root` (str): PDK root directory
- `pdk` (str): PDK name (default: "sky130A")
- `scl` (str, optional): Standard cell library
- `flow_name` (str, optional): Flow name (default: "Classic")
- `tag` (str, optional): Run tag/identifier
- `frm` (str, optional): Start from step
- `to` (str, optional): End at step
- `skip` (Tuple[str, ...], optional): Steps to skip
- `config_override_strings` (List[str], optional): Config overrides
- `design_dir` (str, optional): Design directory
- `initial_state_overrides` (Dict[str, str], optional): State overrides
- `save_views_to` (str, optional): Directory to save final views

**Returns:**
Dict with keys:
- `status`: "success" or "failed"
- `state`: Final state dictionary
- `metrics`: Design metrics
- `run_dir`: Run directory path
- `tag`: Run tag used
- `final_views`: Paths to final design files

### run_flow_in_container_task

Execute a LibreLane flow in Docker container.

**Parameters:**
- Same as `run_flow_task`, plus:
- `docker_mounts` (List[str]): Additional volume mounts
- `container_image` (str, optional): Docker image to use

**Returns:**
Dict with keys:
- `status`: "success" or "failed"
- `message`: Status message
- `container_image`: Image used
- `tag`: Run tag

## Examples

See `examples/celery_worker/` directory:

- `README.md`: Detailed documentation and examples
- `celeryconfig.py`: Example Celery configuration
- `submit_task.py`: CLI tool for submitting and monitoring tasks
- `a6hub_example.py`: FastAPI integration example

## Troubleshooting

### Worker not starting

```bash
# Check Redis connection
redis-cli ping

# Verify Celery installation
celery --version

# Check worker registration
celery -A librelane.worker.celery_app inspect registered
```

### Tasks timing out

Increase time limits in config:
```python
task_time_limit = 172800  # 48 hours
```

### Memory issues

Limit concurrency:
```bash
celery -A librelane.worker.celery_app worker --concurrency=1
```

## Contributing

Contributions are welcome! Please see the main LibreLane contributing guidelines.

## License

Copyright 2025 LibreLane Contributors

Licensed under the Apache License, Version 2.0. See LICENSE file for details.

## Support

- Documentation: https://librelane.readthedocs.io/
- Issues: https://github.com/librelane/librelane/issues
- Discussions: https://github.com/librelane/librelane/discussions
