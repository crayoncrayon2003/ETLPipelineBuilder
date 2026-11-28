import multiprocessing
import sys

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

from etlbuilder.utils.logger import AppLogger, setup_logger

applogger = AppLogger(inputdataname="MainModule")
applogger.init_logger("INFO")
logger = setup_logger(__name__)

from etlbuilder.core.plugin_manager.manager import framework_manager

from etlbuilder.api.routers.plugins import router as plugins_router
from etlbuilder.api.routers.pipelines import router as pipelines_router
from etlbuilder.api.routers.proxy_controlled_service import router as controlled_router
from etlbuilder.api.routers.proxy_configured_service import router as configured_router
from etlbuilder.api.routers.schemas import router as schemas_router

app = FastAPI(
    title="ETL Framework API",
    description="An API to interact with the custom ETL framework.",
    version="1.0.0",
)

origins = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(plugins_router, prefix="/api/v1")
app.include_router(pipelines_router, prefix="/api/v1")
app.include_router(schemas_router, prefix="/api/v1")
app.include_router(controlled_router, prefix="/api/v1")
app.include_router(configured_router, prefix="/api/v1")

@app.get("/", tags=["Status"])
async def read_root():
    """Root endpoint to check API status."""
    return {"status": "ok", "message": "Welcome!"}

HOST = "127.0.0.1"
PORT = 8000


def run_server() -> None:
    """
    Starts the API server.

    From source (`python scripts/api/main.py`), the server runs with auto-reload so that
    code changes are picked up during development.

    As a PyInstaller executable (sys.frozen is set), auto-reload is not used. The reloader
    starts its worker by re-executing sys.executable, which in an executable is the
    executable itself; every worker would start another reloader, each extracting the
    bundle into a new temporary directory, and the reloader watches the current directory,
    so those extractions trigger further reloads. The server therefore runs as a single
    process serving the already imported app.
    """
    if getattr(sys, "frozen", False):
        uvicorn.run(app, host=HOST, port=PORT)
    else:
        uvicorn.run("etlbuilder.api.main:app", host=HOST, port=PORT, reload=True)


if __name__ == "__main__":
    # In a PyInstaller executable, a child process created by multiprocessing re-executes
    # the executable. freeze_support() makes such a child run its task and exit instead of
    # running this script again. It does nothing when running from source.
    multiprocessing.freeze_support()
    run_server()