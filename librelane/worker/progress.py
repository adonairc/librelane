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
Progress tracking utilities for Celery tasks.
"""

from typing import Any, Dict, Optional
from logging import Logger


class ProgressCallback:
    """
    Callback handler for tracking flow execution progress in Celery tasks.

    This class can be extended to hook into flow execution events and
    update the Celery task state with progress information.
    """

    def __init__(self, task: Any, logger: Logger):
        """
        Initialize progress callback.

        Args:
            task: Celery task instance
            logger: Task logger
        """
        self.task = task
        self.logger = logger
        self.total_steps = 0
        self.current_step = 0

    def on_flow_start(self, flow_name: str, num_steps: int):
        """
        Called when flow execution starts.

        Args:
            flow_name: Name of the flow being executed
            num_steps: Total number of steps in the flow
        """
        self.total_steps = num_steps
        self.current_step = 0
        self.logger.info(f"Flow '{flow_name}' started with {num_steps} steps")

        self.task.update_state(
            state="PROGRESS",
            meta={
                "status": f"Starting flow: {flow_name}",
                "current": 0,
                "total": num_steps,
                "step": None,
            },
        )

    def on_step_start(self, step_name: str, step_index: int):
        """
        Called when a step starts execution.

        Args:
            step_name: Name of the step
            step_index: Index of the step (0-based)
        """
        self.current_step = step_index
        self.logger.info(
            f"Starting step {step_index + 1}/{self.total_steps}: {step_name}"
        )

        self.task.update_state(
            state="PROGRESS",
            meta={
                "status": f"Running step: {step_name}",
                "current": step_index,
                "total": self.total_steps,
                "step": step_name,
                "step_index": step_index,
            },
        )

    def on_step_complete(self, step_name: str, step_index: int, metrics: Dict[str, Any]):
        """
        Called when a step completes.

        Args:
            step_name: Name of the step
            step_index: Index of the step (0-based)
            metrics: Metrics collected during step execution
        """
        self.logger.info(
            f"Completed step {step_index + 1}/{self.total_steps}: {step_name}"
        )

        self.task.update_state(
            state="PROGRESS",
            meta={
                "status": f"Completed step: {step_name}",
                "current": step_index + 1,
                "total": self.total_steps,
                "step": step_name,
                "step_index": step_index,
                "metrics": metrics,
            },
        )

    def on_step_error(self, step_name: str, step_index: int, error: Exception):
        """
        Called when a step encounters an error.

        Args:
            step_name: Name of the step
            step_index: Index of the step (0-based)
            error: Exception that occurred
        """
        self.logger.error(
            f"Error in step {step_index + 1}/{self.total_steps}: {step_name}"
        )
        self.logger.error(f"Error: {error}")

        self.task.update_state(
            state="PROGRESS",
            meta={
                "status": f"Error in step: {step_name}",
                "current": step_index,
                "total": self.total_steps,
                "step": step_name,
                "step_index": step_index,
                "error": str(error),
            },
        )

    def on_flow_complete(self, final_metrics: Dict[str, Any]):
        """
        Called when flow execution completes.

        Args:
            final_metrics: Final metrics from the completed flow
        """
        self.logger.info("Flow completed successfully")

        self.task.update_state(
            state="PROGRESS",
            meta={
                "status": "Flow completed",
                "current": self.total_steps,
                "total": self.total_steps,
                "metrics": final_metrics,
            },
        )


class StepProgressTracker:
    """
    Tracks progress of individual steps with sub-task granularity.

    This can be used for more fine-grained progress reporting within
    long-running steps (e.g., synthesis, place & route).
    """

    def __init__(self, callback: ProgressCallback, step_name: str):
        """
        Initialize step progress tracker.

        Args:
            callback: Parent progress callback
            step_name: Name of the step being tracked
        """
        self.callback = callback
        self.step_name = step_name
        self.total_subtasks = 0
        self.current_subtask = 0

    def set_total_subtasks(self, total: int):
        """Set the total number of subtasks for this step."""
        self.total_subtasks = total
        self.current_subtask = 0

    def update_subtask(self, subtask_name: str, index: int):
        """
        Update progress for a subtask.

        Args:
            subtask_name: Name of the subtask
            index: Index of the subtask (0-based)
        """
        self.current_subtask = index
        progress_pct = (
            int((index / self.total_subtasks) * 100) if self.total_subtasks > 0 else 0
        )

        self.callback.logger.info(
            f"  [{self.step_name}] Subtask {index + 1}/{self.total_subtasks}: {subtask_name} ({progress_pct}%)"
        )

        self.callback.task.update_state(
            state="PROGRESS",
            meta={
                "status": f"{self.step_name}: {subtask_name}",
                "current": self.callback.current_step,
                "total": self.callback.total_steps,
                "step": self.step_name,
                "subtask": subtask_name,
                "subtask_progress": progress_pct,
            },
        )
