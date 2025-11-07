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
Celery tasks for executing LibreLane flows.
"""

import os
import sys
import json
import tempfile
import traceback
from typing import Any, Dict, List, Optional, Sequence, Tuple
from pathlib import Path

from celery import Task
from celery.utils.log import get_task_logger

from .celery_app import celery_app
from .progress import ProgressCallback
from ..state import State, DesignFormat
from ..config import Config, InvalidConfig, PassedDirectoryError
from ..flows import Flow, SequentialFlow, FlowException, FlowError
from .. import common
from ..container import run_in_container
from ..__version__ import __version__

logger = get_task_logger(__name__)


class FlowTask(Task):
    """
    Base task class for LibreLane flow execution with progress tracking.
    """

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        """Called when the task fails."""
        logger.error(f"Task {task_id} failed: {exc}")
        logger.error(f"Traceback: {einfo}")

    def on_success(self, retval, task_id, args, kwargs):
        """Called when the task succeeds."""
        logger.info(f"Task {task_id} completed successfully")

    def on_retry(self, exc, task_id, args, kwargs, einfo):
        """Called when the task is retried."""
        logger.warning(f"Task {task_id} is being retried: {exc}")


@celery_app.task(
    base=FlowTask,
    bind=True,
    name="librelane.worker.tasks.run_flow_task",
    track_started=True,
)
def run_flow_task(
    self,
    config_files: Sequence[str],
    pdk_root: Optional[str] = None,
    pdk: str = "sky130A",
    scl: Optional[str] = None,
    flow_name: Optional[str] = None,
    tag: Optional[str] = None,
    frm: Optional[str] = None,
    to: Optional[str] = None,
    skip: Tuple[str, ...] = (),
    config_override_strings: List[str] = None,
    design_dir: Optional[str] = None,
    initial_state_overrides: Optional[Dict[str, str]] = None,
    save_views_to: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Execute a LibreLane flow as a Celery task.

    Args:
        config_files: List of configuration file paths
        pdk_root: Path to PDK root directory
        pdk: PDK name (default: sky130A)
        scl: Standard cell library name
        flow_name: Name of the flow to run (default: Classic)
        tag: Run tag/identifier
        frm: Start from this step
        to: End at this step
        skip: Tuple of step IDs to skip
        config_override_strings: List of config overrides (KEY=VALUE format)
        design_dir: Design directory path
        initial_state_overrides: Dictionary of design format overrides
        save_views_to: Directory to save final views

    Returns:
        Dictionary containing:
            - status: "success" or "failed"
            - state: Final state as dictionary (if successful)
            - metrics: Design metrics (if successful)
            - error: Error message (if failed)
            - run_dir: Path to run directory
            - tag: Run tag used

    Raises:
        FlowException: If flow encounters an unexpected error
        FlowError: If flow encounters a processing error
        InvalidConfig: If configuration is invalid
    """
    logger.info(f"Starting LibreLane flow task: {self.request.id}")
    logger.info(f"Config files: {config_files}")
    logger.info(f"PDK: {pdk}, Flow: {flow_name or 'Classic'}")

    if config_override_strings is None:
        config_override_strings = []

    # Update task state to show progress
    self.update_state(
        state="PROGRESS",
        meta={
            "status": "Initializing flow",
            "current": 0,
            "total": 100,
        },
    )

    try:
        # Validate config files exist
        for config_file in config_files:
            if not os.path.exists(config_file):
                raise ValueError(f"Config file not found: {config_file}")

        # Determine target flow
        TargetFlow: Optional[type[Flow]] = Flow.factory.get("Classic")

        for config_file in config_files:
            if meta := Config.get_meta(config_file):
                target_flow_desc = meta.flow or "Classic"

                if isinstance(target_flow_desc, str):
                    if found := Flow.factory.get(target_flow_desc):
                        TargetFlow = found
                    else:
                        raise ValueError(
                            f"Unknown flow '{meta.flow}' specified in configuration file's 'meta' object."
                        )
                elif isinstance(target_flow_desc, list):
                    TargetFlow = SequentialFlow.make(target_flow_desc)

                if meta.substituting_steps is not None and issubclass(
                    TargetFlow, SequentialFlow
                ):
                    TargetFlow = TargetFlow.Substitute(meta.substituting_steps)

        if flow_name is not None:
            if found := Flow.factory.get(flow_name):
                TargetFlow = found
            else:
                raise ValueError(f"Unknown flow '{flow_name}'")

        assert TargetFlow is not None, "TargetFlow is unexpectedly None"

        # Handle initial state overrides
        with_initial_state: Optional[State] = None
        if initial_state_overrides:
            overrides = {}
            for df_id, path in initial_state_overrides.items():
                design_format = DesignFormat.by_id(df_id)
                if design_format is None:
                    raise ValueError(f"Invalid design format ID: '{df_id}'")
                overrides[design_format] = common.Path(path)

            with_initial_state = State(overrides=overrides)

        # Initialize flow
        kwargs: Dict[str, Any] = {
            "pdk_root": pdk_root,
            "pdk": pdk,
            "scl": scl,
            "config_override_strings": config_override_strings,
            "design_dir": design_dir,
        }
        flow = TargetFlow(config_files, **kwargs)

        logger.info(f"Initialized flow: {flow.__class__.__name__}")

        # Create progress callback
        progress_callback = ProgressCallback(self, logger)

        # Execute flow with progress tracking
        self.update_state(
            state="PROGRESS",
            meta={
                "status": "Running flow",
                "current": 5,
                "total": 100,
            },
        )

        state_out = flow.start(
            tag=tag,
            last_run=False,
            frm=frm,
            to=to,
            skip=skip,
            with_initial_state=with_initial_state,
            reproducible=None,
            overwrite=False,
        )

        # Save views if requested
        if save_views_to:
            logger.info(f"Saving views to: {save_views_to}")
            state_out.save_snapshot(save_views_to)

        # Extract metrics and state information
        result = {
            "status": "success",
            "state": state_out.to_raw_dict() if state_out else {},
            "metrics": state_out.metrics if state_out else {},
            "run_dir": str(flow.run_dir) if hasattr(flow, "run_dir") else None,
            "tag": flow.run_tag if hasattr(flow, "run_tag") else tag,
            "final_views": {},
        }

        # Extract final views paths
        if state_out:
            for design_format in DesignFormat:
                if design_format in state_out:
                    result["final_views"][design_format.id] = str(
                        state_out[design_format]
                    )

        logger.info("Flow completed successfully")
        return result

    except PassedDirectoryError as e:
        error_msg = f"PassedDirectoryError: {e}"
        logger.error(error_msg)
        raise ValueError(error_msg)

    except InvalidConfig as e:
        error_msg = f"Invalid configuration in {e.config}"
        if e.errors:
            error_msg += f"\nErrors: {'; '.join(e.errors)}"
        if e.warnings:
            error_msg += f"\nWarnings: {'; '.join(e.warnings)}"
        logger.error(error_msg)
        raise ValueError(error_msg)

    except FlowException as e:
        error_msg = f"Flow encountered an unexpected error: {e}"
        logger.error(error_msg)
        logger.error(traceback.format_exc())
        raise

    except FlowError as e:
        error_msg = f"Flow processing error: {e}"
        logger.error(error_msg)
        raise

    except Exception as e:
        error_msg = f"Unexpected error: {e}"
        logger.error(error_msg)
        logger.error(traceback.format_exc())
        raise


@celery_app.task(
    base=FlowTask,
    bind=True,
    name="librelane.worker.tasks.run_flow_in_container_task",
    track_started=True,
)
def run_flow_in_container_task(
    self,
    config_files: Sequence[str],
    pdk_root: Optional[str] = None,
    pdk: str = "sky130A",
    scl: Optional[str] = None,
    flow_name: Optional[str] = None,
    tag: Optional[str] = None,
    frm: Optional[str] = None,
    to: Optional[str] = None,
    skip: Tuple[str, ...] = (),
    config_override_strings: List[str] = None,
    design_dir: Optional[str] = None,
    docker_mounts: List[str] = None,
    container_image: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Execute a LibreLane flow in a Docker container as a Celery task.

    This is useful for a6hub integration where LibreLane runs in containers
    with isolated environments and mounted PDKs.

    Args:
        config_files: List of configuration file paths
        pdk_root: Path to PDK root directory
        pdk: PDK name (default: sky130A)
        scl: Standard cell library name
        flow_name: Name of the flow to run (default: Classic)
        tag: Run tag/identifier
        frm: Start from this step
        to: End at this step
        skip: Tuple of step IDs to skip
        config_override_strings: List of config overrides (KEY=VALUE format)
        design_dir: Design directory path
        docker_mounts: Additional Docker mount points
        container_image: Docker image to use (default: ghcr.io/librelane/librelane:VERSION)

    Returns:
        Dictionary containing:
            - status: "success" or "failed"
            - exit_code: Container exit code
            - output: Container output logs
            - run_dir: Path to run directory (mounted path)
            - tag: Run tag used

    Raises:
        ValueError: If container execution fails
    """
    logger.info(f"Starting LibreLane containerized flow task: {self.request.id}")
    logger.info(f"Config files: {config_files}")

    if config_override_strings is None:
        config_override_strings = []

    if docker_mounts is None:
        docker_mounts = []

    # Update task state
    self.update_state(
        state="PROGRESS",
        meta={
            "status": "Preparing container",
            "current": 0,
            "total": 100,
        },
    )

    try:
        # Build command arguments
        argv = ["python3", "-m", "librelane"]

        # Add config files
        for config_file in config_files:
            argv.append(config_file)

        # Add optional arguments
        if pdk_root:
            argv.extend(["--pdk-root", pdk_root])
        if pdk:
            argv.extend(["--pdk", pdk])
        if scl:
            argv.extend(["--scl", scl])
        if flow_name:
            argv.extend(["--flow", flow_name])
        if tag:
            argv.extend(["--tag", tag])
        if frm:
            argv.extend(["--from", frm])
        if to:
            argv.extend(["--to", to])
        for skip_step in skip:
            argv.extend(["--skip", skip_step])
        if design_dir:
            argv.extend(["--design-dir", design_dir])

        # Add config overrides
        for override in config_override_strings:
            argv.extend(["-o", override])

        # Determine container image
        if container_image is None:
            container_image = os.getenv(
                "LIBRELANE_IMAGE_OVERRIDE", f"ghcr.io/librelane/librelane:{__version__}"
            )

        logger.info(f"Using container image: {container_image}")
        logger.info(f"Command: {' '.join(argv)}")

        # Update state
        self.update_state(
            state="PROGRESS",
            meta={
                "status": "Running container",
                "current": 10,
                "total": 100,
            },
        )

        # Run in container
        run_in_container(
            container_image,
            argv,
            pdk_root=pdk_root,
            other_mounts=docker_mounts,
            tty=False,
        )

        logger.info("Container execution completed successfully")

        return {
            "status": "success",
            "message": "Flow completed in container",
            "container_image": container_image,
            "tag": tag,
        }

    except Exception as e:
        error_msg = f"Container execution failed: {e}"
        logger.error(error_msg)
        logger.error(traceback.format_exc())
        raise ValueError(error_msg)
