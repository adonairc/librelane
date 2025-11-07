#!/usr/bin/env python3
"""
Example integration with a6hub web platform.

This shows how to integrate LibreLane Celery worker with a FastAPI backend
for a6hub-style web application.
"""

from typing import Optional, List, Dict, Any
from enum import Enum
from datetime import datetime
from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, Field
from celery.result import AsyncResult

from librelane.worker.celery_app import celery_app
from librelane.worker.tasks import run_flow_in_container_task


# Pydantic models for API
class PDKType(str, Enum):
    """Supported PDK types."""

    SKY130A = "sky130A"
    SKY130B = "sky130B"
    GF180MCU = "gf180mcuC"


class FlowPreset(str, Enum):
    """Flow quality presets."""

    MINIMAL = "minimal"
    BALANCED = "balanced"
    HIGH_QUALITY = "high_quality"


class BuildConfig(BaseModel):
    """Build configuration for a6hub."""

    design_name: str = Field(..., description="Name of the design")
    verilog_files: List[str] = Field(..., description="Paths to Verilog source files")
    pdk: PDKType = Field(PDKType.SKY130A, description="PDK to use")
    clock_period: float = Field(10.0, description="Clock period in ns", gt=0)
    clock_port: str = Field("clk", description="Clock port name")
    preset: FlowPreset = Field(
        FlowPreset.BALANCED, description="Quality preset for flow"
    )

    # Advanced options
    core_utilization: Optional[float] = Field(
        None, description="Core utilization percentage", ge=0, le=100
    )
    target_density: Optional[float] = Field(
        None, description="Placement target density", ge=0, le=1
    )
    routing_layers: Optional[int] = Field(
        None, description="Number of routing metal layers", ge=1
    )

    # Container options
    pdk_root: str = Field("/pdk", description="PDK root path in container")
    design_dir: str = Field("/workspace", description="Design directory in container")


class BuildStatus(str, Enum):
    """Build status values."""

    PENDING = "pending"
    STARTED = "started"
    PROGRESS = "progress"
    SUCCESS = "success"
    FAILURE = "failure"
    REVOKED = "revoked"


class BuildResponse(BaseModel):
    """Response for build creation."""

    task_id: str
    status: BuildStatus
    message: str


class BuildStatusResponse(BaseModel):
    """Response for build status query."""

    task_id: str
    status: BuildStatus
    progress: Optional[Dict[str, Any]] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    created_at: Optional[datetime] = None


# FastAPI application
app = FastAPI(
    title="a6hub LibreLane Integration",
    description="Web API for ASIC design using LibreLane",
    version="1.0.0",
)


def generate_config_json(config: BuildConfig, output_path: str) -> str:
    """
    Generate LibreLane config.json from BuildConfig.

    Args:
        config: Build configuration
        output_path: Path to write config.json

    Returns:
        Path to generated config file
    """
    import json

    # Base configuration
    librelane_config = {
        "DESIGN_NAME": config.design_name,
        "VERILOG_FILES": config.verilog_files,
        "CLOCK_PERIOD": config.clock_period,
        "CLOCK_PORT": config.clock_port,
    }

    # Apply preset configurations
    if config.preset == FlowPreset.MINIMAL:
        librelane_config.update(
            {
                "FP_CORE_UTIL": 40,
                "PL_TARGET_DENSITY": 0.50,
                "GRT_OVERFLOW_ITERS": 50,
            }
        )
    elif config.preset == FlowPreset.BALANCED:
        librelane_config.update(
            {
                "FP_CORE_UTIL": 45,
                "PL_TARGET_DENSITY": 0.55,
                "GRT_OVERFLOW_ITERS": 100,
            }
        )
    elif config.preset == FlowPreset.HIGH_QUALITY:
        librelane_config.update(
            {
                "FP_CORE_UTIL": 50,
                "PL_TARGET_DENSITY": 0.60,
                "GRT_OVERFLOW_ITERS": 150,
                "PL_RESIZER_TIMING_OPTIMIZATIONS": True,
                "GLB_RESIZER_TIMING_OPTIMIZATIONS": True,
            }
        )

    # Override with custom values if provided
    if config.core_utilization is not None:
        librelane_config["FP_CORE_UTIL"] = config.core_utilization

    if config.target_density is not None:
        librelane_config["PL_TARGET_DENSITY"] = config.target_density

    if config.routing_layers is not None:
        librelane_config["RT_MAX_LAYER"] = f"met{config.routing_layers}"

    # Write config file
    config_path = f"{output_path}/config.json"
    with open(config_path, "w") as f:
        json.dump(librelane_config, f, indent=2)

    return config_path


@app.post("/api/builds/", response_model=BuildResponse)
async def create_build(config: BuildConfig):
    """
    Create a new ASIC build job.

    This endpoint submits a LibreLane flow execution task to the Celery worker.
    """
    try:
        # Generate config.json
        import tempfile
        import os

        temp_dir = tempfile.mkdtemp(prefix="a6hub_build_")
        config_path = generate_config_json(config, temp_dir)

        # Prepare Docker mounts
        docker_mounts = [
            f"{temp_dir}:/workspace",
            f"{config.pdk_root}:/pdk",
        ]

        # Submit Celery task
        result = run_flow_in_container_task.delay(
            config_files=["/workspace/config.json"],
            pdk_root="/pdk",
            pdk=config.pdk.value,
            docker_mounts=docker_mounts,
            tag=f"{config.design_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
        )

        return BuildResponse(
            task_id=result.id,
            status=BuildStatus.PENDING,
            message="Build job submitted successfully",
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to create build: {str(e)}")


@app.get("/api/builds/{task_id}/status", response_model=BuildStatusResponse)
async def get_build_status(task_id: str):
    """
    Get the status of a build job.

    Returns current status, progress information, and results when complete.
    """
    try:
        task = AsyncResult(task_id, app=celery_app)

        response = BuildStatusResponse(
            task_id=task_id, status=BuildStatus(task.status.lower())
        )

        if task.status == "PROGRESS":
            response.progress = task.info

        elif task.status == "SUCCESS":
            response.result = task.result

        elif task.status == "FAILURE":
            response.error = str(task.info)

        return response

    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Failed to get build status: {str(e)}"
        )


@app.delete("/api/builds/{task_id}")
async def cancel_build(task_id: str):
    """
    Cancel a running build job.
    """
    try:
        task = AsyncResult(task_id, app=celery_app)

        if task.status in ["PENDING", "STARTED", "PROGRESS"]:
            task.revoke(terminate=True)
            return {"message": f"Build {task_id} cancelled"}
        else:
            return {"message": f"Build {task_id} is {task.status}, cannot cancel"}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to cancel build: {str(e)}")


@app.get("/api/builds/")
async def list_builds():
    """
    List all builds (requires Celery result backend with persistence).
    """
    # This would require additional infrastructure to track all tasks
    # For production, you'd want to store task IDs in a database
    return {
        "message": "This endpoint requires additional database integration",
        "note": "Use Flower or store task IDs in your application database",
    }


@app.get("/api/health")
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "celery_broker": celery_app.conf.broker_url,
        "celery_backend": celery_app.conf.result_backend,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
