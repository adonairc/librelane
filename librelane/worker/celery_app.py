# Copyright 2025 LibreLane Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Celery application configuration for LibreLane worker.
"""

import os
from celery import Celery

# Create Celery application instance
celery_app = Celery("librelane")

# Load configuration from environment or default settings
celery_app.config_from_object(
    {
        # Broker settings
        "broker_url": os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0"),
        # Result backend settings
        "result_backend": os.getenv(
            "CELERY_RESULT_BACKEND", "redis://localhost:6379/0"
        ),
        # Task serialization
        "task_serializer": "json",
        "result_serializer": "json",
        "accept_content": ["json"],
        # Timezone settings
        "timezone": "UTC",
        "enable_utc": True,
        # Task result settings
        "result_extended": True,
        "result_expires": 86400,  # 24 hours
        # Task execution settings
        "task_track_started": True,
        "task_time_limit": 86400,  # 24 hours max per task
        "task_soft_time_limit": 82800,  # 23 hours soft limit
        # Worker settings
        "worker_prefetch_multiplier": 1,  # Process one task at a time
        "worker_max_tasks_per_child": 10,  # Restart worker after 10 tasks
        # Task routing
        "task_routes": {
            "librelane.worker.tasks.run_flow_task": {"queue": "librelane_flows"},
            "librelane.worker.tasks.run_flow_in_container_task": {
                "queue": "librelane_flows"
            },
        },
        # Result backend settings for large results
        "result_backend_transport_options": {
            "master_name": "mymaster",
            "socket_keepalive": True,
            "socket_keepalive_options": {
                1: 1,  # TCP_KEEPIDLE
                2: 1,  # TCP_KEEPINTVL
                3: 3,  # TCP_KEEPCNT
            },
            "retry_on_timeout": True,
        },
    }
)

# Allow configuration override from external file
celery_app.config_from_envvar("LIBRELANE_CELERY_CONFIG", silent=True)

# Auto-discover tasks in this package
celery_app.autodiscover_tasks(["librelane.worker"])


if __name__ == "__main__":
    celery_app.start()
