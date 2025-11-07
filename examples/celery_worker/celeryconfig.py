# Example Celery configuration for LibreLane worker
# This file can be used with: export LIBRELANE_CELERY_CONFIG=/path/to/celeryconfig.py

# Broker settings - Redis
broker_url = 'redis://localhost:6379/0'

# Result backend - Redis
result_backend = 'redis://localhost:6379/0'

# Task serialization
task_serializer = 'json'
result_serializer = 'json'
accept_content = ['json']

# Timezone settings
timezone = 'UTC'
enable_utc = True

# Task result settings
result_extended = True
result_expires = 86400  # 24 hours

# Task execution settings
task_track_started = True
task_time_limit = 86400  # 24 hours max per task
task_soft_time_limit = 82800  # 23 hours soft limit

# Worker settings
worker_prefetch_multiplier = 1  # Process one task at a time
worker_max_tasks_per_child = 10  # Restart worker after 10 tasks to prevent memory leaks

# Logging
worker_log_format = '[%(asctime)s: %(levelname)s/%(processName)s] %(message)s'
worker_task_log_format = '[%(asctime)s: %(levelname)s/%(processName)s][%(task_name)s(%(task_id)s)] %(message)s'

# Task routing
task_routes = {
    'librelane.worker.tasks.run_flow_task': {
        'queue': 'librelane_flows'
    },
    'librelane.worker.tasks.run_flow_in_container_task': {
        'queue': 'librelane_flows'
    },
}

# Result backend transport options
result_backend_transport_options = {
    'retry_on_timeout': True,
    'socket_keepalive': True,
}

# Broker transport options
broker_transport_options = {
    'visibility_timeout': 86400,  # 24 hours
    'socket_keepalive': True,
}
