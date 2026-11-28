import os
from fastapi import APIRouter, HTTPException, BackgroundTasks
import json

# Import the specific Pydantic model directly from its source file.
from etlbuilder.api.schemas.pipeline import PipelineDefinition
from etlbuilder.api.services.pipeline_service import run_pipeline_from_definition

from etlbuilder.utils.logger import setup_logger

logger = setup_logger(__name__)

# Saved pipeline definitions are stored under backend/scripts/data/pipeline_definitions.
# This file is backend/scripts/etlbuilder/api/routers/pipelines.py, four levels below
# backend/scripts.
current_file_path = os.path.abspath(__file__)
scripts_dir = current_file_path
for _ in range(4):
    scripts_dir = os.path.dirname(scripts_dir)

# Define a standardized directory for storing pipeline JSON definitions.
PIPELINE_DEFINITIONS_DIR = os.path.join(scripts_dir, "data", "pipeline_definitions")
os.makedirs(PIPELINE_DEFINITIONS_DIR, exist_ok=True)


def _save_pipeline_definition(pipeline_def: PipelineDefinition) -> str:
    """
    Helper function to save a pipeline definition to a standardized JSON file.
    This file can be used for batch execution or auditing.
    """
    # Create a filename-safe version of the pipeline name.
    safe_name = "".join(c if c.isalnum() else "_" for c in pipeline_def.name)
    file_path = os.path.join(PIPELINE_DEFINITIONS_DIR, f"{safe_name}.json")

    # Use the Pydantic model's `model_dump_json` for clean serialization.
    with open(file_path, 'w', encoding='utf-8') as f:
        f.write(pipeline_def.model_dump_json(indent=2))

    logger.info(f"Pipeline definition saved to: {file_path}")
    return file_path


router = APIRouter(
    prefix="/pipelines",
    tags=["Pipelines"],
)


@router.post("/run", status_code=202)
async def run_pipeline(
    pipeline_def: PipelineDefinition,
    background_tasks: BackgroundTasks
):
    """
    Receives a pipeline definition and triggers an IMMEDIATE one-time run.
    """
    try:
        logger.info(f"Received request for an immediate run of pipeline: {pipeline_def.name}")

        # Delegate the execution to the service layer, running it in the background.
        # Relative paths in the parameters are resolved against the current working
        # directory, i.e. the directory the server was started from (backend/ in the
        # documented setup). A path derived from this file's location would not exist
        # when the package is installed from a wheel or bundled into an executable.
        background_tasks.add_task(
            run_pipeline_from_definition,
            pipeline_def,
            os.getcwd()
        )

        return {
            "message": "Immediate pipeline execution started.",
            "pipeline_name": pipeline_def.name
        }
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Failed to start pipeline run: {e}")
