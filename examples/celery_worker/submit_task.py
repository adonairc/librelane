#!/usr/bin/env python3
"""
Example script to submit a LibreLane flow task to Celery worker.

Usage:
    python submit_task.py --config path/to/config.json --pdk-root /pdk --pdk sky130A
"""

import argparse
import time
from celery.result import AsyncResult
from librelane.worker.celery_app import celery_app
from librelane.worker.tasks import run_flow_task, run_flow_in_container_task


def submit_flow_task(
    config_files,
    pdk_root,
    pdk="sky130A",
    scl=None,
    flow_name=None,
    tag=None,
    use_container=False,
):
    """
    Submit a flow task to Celery worker.

    Args:
        config_files: List of config file paths
        pdk_root: PDK root directory
        pdk: PDK name
        scl: Standard cell library
        flow_name: Flow name
        tag: Run tag
        use_container: Whether to run in container

    Returns:
        Task ID
    """
    if use_container:
        result = run_flow_in_container_task.delay(
            config_files=config_files,
            pdk_root=pdk_root,
            pdk=pdk,
            scl=scl,
            flow_name=flow_name,
            tag=tag,
            docker_mounts=[f"{pdk_root}:{pdk_root}"],
        )
    else:
        result = run_flow_task.delay(
            config_files=config_files,
            pdk_root=pdk_root,
            pdk=pdk,
            scl=scl,
            flow_name=flow_name,
            tag=tag,
        )

    print(f"Task submitted successfully!")
    print(f"Task ID: {result.id}")
    print(f"Status: {result.status}")

    return result.id


def monitor_task(task_id, poll_interval=5):
    """
    Monitor a task's progress and wait for completion.

    Args:
        task_id: Task ID to monitor
        poll_interval: Seconds between status checks
    """
    task = AsyncResult(task_id, app=celery_app)

    print(f"\nMonitoring task: {task_id}")
    print("=" * 60)

    last_status = None
    last_step = None

    while True:
        status = task.status
        info = task.info

        # Print status changes
        if status != last_status:
            print(f"\nStatus: {status}")
            last_status = status

        # Print progress for PROGRESS state
        if status == "PROGRESS" and isinstance(info, dict):
            current_step = info.get("step", "Unknown")

            # Print step changes
            if current_step != last_step:
                print(f"  Current step: {current_step}")
                last_step = current_step

            # Print progress
            current = info.get("current", 0)
            total = info.get("total", 0)
            if total > 0:
                progress_pct = int((current / total) * 100)
                print(f"  Progress: {current}/{total} ({progress_pct}%)", end="\r")

            # Print subtask info if available
            if "subtask" in info:
                print(f"\n  Subtask: {info['subtask']}", end="")
                if "subtask_progress" in info:
                    print(f" ({info['subtask_progress']}%)")
                else:
                    print()

        # Check for completion
        elif status == "SUCCESS":
            print("\n\nTask completed successfully!")
            result = task.result
            print("\nResults:")
            print(f"  Status: {result.get('status')}")
            print(f"  Run directory: {result.get('run_dir')}")
            print(f"  Tag: {result.get('tag')}")

            if "final_views" in result:
                print("\nFinal views:")
                for view_type, path in result["final_views"].items():
                    print(f"  {view_type}: {path}")

            if "metrics" in result and result["metrics"]:
                print("\nMetrics:")
                for key, value in result["metrics"].items():
                    print(f"  {key}: {value}")

            break

        elif status == "FAILURE":
            print("\n\nTask failed!")
            print(f"Error: {task.info}")
            break

        elif status == "REVOKED":
            print("\n\nTask was revoked/cancelled")
            break

        # Wait before next poll
        time.sleep(poll_interval)

    print("=" * 60)


def main():
    parser = argparse.ArgumentParser(
        description="Submit LibreLane flow task to Celery worker"
    )

    parser.add_argument(
        "--config",
        "-c",
        required=True,
        action="append",
        dest="config_files",
        help="Configuration file path (can specify multiple)",
    )
    parser.add_argument(
        "--pdk-root",
        required=True,
        help="PDK root directory",
    )
    parser.add_argument(
        "--pdk",
        default="sky130A",
        help="PDK name (default: sky130A)",
    )
    parser.add_argument(
        "--scl",
        help="Standard cell library",
    )
    parser.add_argument(
        "--flow",
        dest="flow_name",
        help="Flow name (default: Classic)",
    )
    parser.add_argument(
        "--tag",
        help="Run tag/identifier",
    )
    parser.add_argument(
        "--container",
        action="store_true",
        help="Run in Docker container",
    )
    parser.add_argument(
        "--monitor",
        "-m",
        action="store_true",
        help="Monitor task progress and wait for completion",
    )
    parser.add_argument(
        "--task-id",
        help="Monitor existing task by ID",
    )
    parser.add_argument(
        "--poll-interval",
        type=int,
        default=5,
        help="Seconds between status checks when monitoring (default: 5)",
    )

    args = parser.parse_args()

    if args.task_id:
        # Monitor existing task
        monitor_task(args.task_id, args.poll_interval)
    else:
        # Submit new task
        task_id = submit_flow_task(
            config_files=args.config_files,
            pdk_root=args.pdk_root,
            pdk=args.pdk,
            scl=args.scl,
            flow_name=args.flow_name,
            tag=args.tag,
            use_container=args.container,
        )

        if args.monitor:
            print("\nStarting monitoring...")
            time.sleep(2)  # Give task time to start
            monitor_task(task_id, args.poll_interval)
        else:
            print(
                f"\nTo monitor this task, run:\n  python {__file__} --task-id {task_id} --monitor"
            )


if __name__ == "__main__":
    main()
