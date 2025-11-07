# LibreLane Celery Worker Example

This example demonstrates how to use LibreLane as a Celery worker for asynchronous ASIC design flow execution.

## Overview

The Celery worker interface allows you to:
- Run LibreLane flows asynchronously in the background
- Track progress of long-running design flows
- Integrate LibreLane with web applications (like a6hub)
- Scale design execution across multiple worker nodes
- Queue multiple design jobs

## Prerequisites

1. **Install dependencies:**
```bash
pip install celery redis
```

2. **Redis server running:**
```bash
# Install Redis
sudo apt-get install redis-server

# Start Redis
redis-server
```

3. **LibreLane installed:**
```bash
pip install librelane
```

## Quick Start

### 1. Start the Celery Worker

```bash
# From the LibreLane directory
celery -A librelane.worker.celery_app worker --loglevel=info --queue=librelane_flows
```

### 2. Submit a Flow Task

```python
from librelane.worker.tasks import run_flow_task

# Submit a flow execution task
result = run_flow_task.delay(
    config_files=["examples/spm/config.json"],
    pdk_root="/path/to/pdk",
    pdk="sky130A",
    tag="my_run_001"
)

# Get task ID
print(f"Task ID: {result.id}")

# Check status
print(f"Status: {result.status}")

# Wait for result (blocking)
final_state = result.get(timeout=86400)  # 24 hour timeout
print(f"Flow completed: {final_state}")
```

### 3. Monitor Progress

```python
from celery.result import AsyncResult

# Get task by ID
task = AsyncResult(task_id, app=celery_app)

# Check status
print(task.status)  # PENDING, STARTED, PROGRESS, SUCCESS, FAILURE

# Get progress metadata
if task.status == 'PROGRESS':
    info = task.info
    print(f"Current step: {info['step']}")
    print(f"Progress: {info['current']}/{info['total']}")
```

## Configuration

### Environment Variables

Set these environment variables to configure the Celery worker:

```bash
# Broker URL (Redis)
export CELERY_BROKER_URL="redis://localhost:6379/0"

# Result backend
export CELERY_RESULT_BACKEND="redis://localhost:6379/0"

# Custom configuration file
export LIBRELANE_CELERY_CONFIG="/path/to/celeryconfig.py"

# LibreLane container image (for containerized tasks)
export LIBRELANE_IMAGE_OVERRIDE="ghcr.io/librelane/librelane:2.4.5"
```

### Custom Configuration File

Create a `celeryconfig.py`:

```python
# Broker settings
broker_url = 'redis://localhost:6379/0'
result_backend = 'redis://localhost:6379/0'

# Task settings
task_serializer = 'json'
result_serializer = 'json'
accept_content = ['json']
timezone = 'UTC'
enable_utc = True

# Task execution
task_time_limit = 86400  # 24 hours
task_soft_time_limit = 82800  # 23 hours

# Worker settings
worker_prefetch_multiplier = 1
worker_max_tasks_per_child = 10

# Result backend settings
result_expires = 86400  # 24 hours
```

## Usage Examples

### Example 1: Basic Flow Execution

```python
from librelane.worker.tasks import run_flow_task

result = run_flow_task.delay(
    config_files=["config.json"],
    pdk_root="/pdk",
    pdk="sky130A",
)

# Wait for completion
state = result.get()
print(f"Final GDS: {state['final_views']['gds']}")
print(f"Metrics: {state['metrics']}")
```

### Example 2: Containerized Execution

```python
from librelane.worker.tasks import run_flow_in_container_task

result = run_flow_in_container_task.delay(
    config_files=["/designs/my_design/config.json"],
    pdk_root="/pdk",
    pdk="sky130A",
    docker_mounts=["/designs:/designs", "/pdk:/pdk"],
    container_image="ghcr.io/librelane/librelane:latest"
)

result.get()
```

### Example 3: Partial Flow Execution

```python
# Run only synthesis to floorplan steps
result = run_flow_task.delay(
    config_files=["config.json"],
    pdk_root="/pdk",
    pdk="sky130A",
    frm="synthesis",
    to="floorplan",
    tag="partial_run"
)
```

### Example 4: Configuration Overrides

```python
result = run_flow_task.delay(
    config_files=["config.json"],
    pdk_root="/pdk",
    pdk="sky130A",
    config_override_strings=[
        "CLOCK_PERIOD=15",
        "FP_CORE_UTIL=50",
        "PL_TARGET_DENSITY=0.55"
    ]
)
```

## Integration with a6hub

For a6hub web platform integration:

### Backend (FastAPI/Django)

```python
from fastapi import FastAPI, BackgroundTasks
from librelane.worker.tasks import run_flow_in_container_task

app = FastAPI()

@app.post("/api/builds/")
async def create_build(build_config: BuildConfig):
    # Submit Celery task
    result = run_flow_in_container_task.delay(
        config_files=[build_config.config_path],
        pdk_root=build_config.pdk_root,
        pdk=build_config.pdk,
        docker_mounts=[
            f"{build_config.design_dir}:/workspace",
            f"{build_config.pdk_root}:/pdk"
        ]
    )

    return {
        "task_id": result.id,
        "status": "submitted"
    }

@app.get("/api/builds/{task_id}/status")
async def get_build_status(task_id: str):
    task = AsyncResult(task_id)

    response = {
        "task_id": task_id,
        "status": task.status
    }

    if task.status == 'PROGRESS':
        response["progress"] = task.info
    elif task.status == 'SUCCESS':
        response["result"] = task.result
    elif task.status == 'FAILURE':
        response["error"] = str(task.info)

    return response
```

### Frontend Polling

```typescript
async function pollBuildStatus(taskId: string) {
  const response = await fetch(`/api/builds/${taskId}/status`);
  const data = await response.json();

  if (data.status === 'PROGRESS') {
    console.log(`Step: ${data.progress.step}`);
    console.log(`Progress: ${data.progress.current}/${data.progress.total}`);
    // Continue polling
    setTimeout(() => pollBuildStatus(taskId), 2000);
  } else if (data.status === 'SUCCESS') {
    console.log('Build completed!', data.result);
  } else if (data.status === 'FAILURE') {
    console.error('Build failed:', data.error);
  }
}
```

## Monitoring

### Flower - Celery Monitoring Tool

Install and run Flower to monitor tasks:

```bash
pip install flower
celery -A librelane.worker.celery_app flower
```

Access the web interface at `http://localhost:5555`

### Task Inspection

```python
from celery import Celery

app = Celery('librelane')
app.config_from_object('celeryconfig')

# Inspect active tasks
inspect = app.control.inspect()
print(inspect.active())

# Get registered tasks
print(inspect.registered())

# Get worker stats
print(inspect.stats())
```

## Production Deployment

### Supervisor Configuration

Create `/etc/supervisor/conf.d/librelane-worker.conf`:

```ini
[program:librelane-worker]
command=/usr/local/bin/celery -A librelane.worker.celery_app worker --loglevel=info --queue=librelane_flows --concurrency=2
directory=/opt/librelane
user=librelane
autostart=true
autorestart=true
redirect_stderr=true
stdout_logfile=/var/log/librelane-worker.log
```

### Docker Compose

```yaml
version: '3.8'

services:
  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    volumes:
      - redis-data:/data

  librelane-worker:
    image: ghcr.io/librelane/librelane:latest
    command: celery -A librelane.worker.celery_app worker --loglevel=info --queue=librelane_flows
    environment:
      - CELERY_BROKER_URL=redis://redis:6379/0
      - CELERY_RESULT_BACKEND=redis://redis:6379/0
    volumes:
      - /path/to/designs:/designs
      - /path/to/pdk:/pdk
    depends_on:
      - redis

volumes:
  redis-data:
```

### Scaling Workers

Run multiple workers for parallel processing:

```bash
# Worker 1
celery -A librelane.worker.celery_app worker --loglevel=info --queue=librelane_flows --hostname=worker1@%h

# Worker 2
celery -A librelane.worker.celery_app worker --loglevel=info --queue=librelane_flows --hostname=worker2@%h

# Worker 3 (on different machine)
celery -A librelane.worker.celery_app worker --loglevel=info --queue=librelane_flows --hostname=worker3@%h
```

## Troubleshooting

### Task Not Starting

1. Check if worker is running:
```bash
celery -A librelane.worker.celery_app inspect active
```

2. Verify Redis connection:
```bash
redis-cli ping
```

3. Check worker logs for errors

### Task Timeout

Increase time limits in configuration:
```python
task_time_limit = 172800  # 48 hours
task_soft_time_limit = 168000  # 46 hours
```

### Memory Issues

Limit concurrent tasks per worker:
```bash
celery -A librelane.worker.celery_app worker --concurrency=1
```

### Progress Not Updating

Ensure `task_track_started=True` in Celery config and task is bound with `bind=True`.

## Additional Resources

- [Celery Documentation](https://docs.celeryproject.org/)
- [LibreLane Documentation](https://librelane.readthedocs.io/)
- [Redis Documentation](https://redis.io/documentation)
- [a6hub Integration Guide](https://github.com/adonairc/a6hub/blob/main/LIBRELANE_INTEGRATION.md)
