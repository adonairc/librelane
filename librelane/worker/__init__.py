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
LibreLane Celery Worker Interface

This package provides a Celery worker interface for running LibreLane ASIC design
flows asynchronously. It enables integration with web applications and distributed
task processing systems.

Example usage:
    from librelane.worker.tasks import run_flow_task

    result = run_flow_task.delay(
        config_files=["config.json"],
        pdk_root="/pdk",
        pdk="sky130A"
    )

    # Check status
    print(result.status)

    # Get results when complete
    state = result.get()
"""

from .celery_app import celery_app
from .tasks import run_flow_task, run_flow_in_container_task

__all__ = ["celery_app", "run_flow_task", "run_flow_in_container_task"]
