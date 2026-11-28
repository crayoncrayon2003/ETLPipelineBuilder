#!/usr/bin/env bash
set -e

# Run from the directory that contains this script so that ./scripts/..., build/ and dist/
# resolve under backend/ wherever the script is started from.
cd "$(dirname "$0")"

# Clean up before build
rm -rf build dist
rm -f ETLPipelineBuilderBackend.spec

# Build with PyInstaller
pyinstaller \
  --noconfirm \
  --clean \
  --onefile \
  --console \
  --name ETLPipelineBuilderBackend \
  --collect-all fastapi \
  --collect-all starlette \
  --collect-all uvicorn \
  --collect-all pydantic \
  --collect-all pydantic_core \
  --collect-all anyio \
  --collect-all multipart \
  --collect-all prefect \
  --collect-all pluggy \
  --collect-all griffe \
  --collect-all yaml \
  --collect-all pandas \
  --collect-all numpy \
  --collect-all duckdb \
  --collect-all pyarrow \
  --collect-all requests \
  --collect-all aiohttp \
  --collect-all httpx \
  --collect-all paramiko \
  --collect-all cryptography \
  --collect-all bcrypt \
  --collect-all nacl \
  --collect-all sqlalchemy \
  --collect-all psycopg2 \
  --collect-all charset_normalizer \
  --collect-all idna \
  --collect-all certifi \
  --collect-all urllib3 \
  --collect-all fiona \
  --collect-all pyproj \
  --collect-all shapely \
  --collect-all geopandas \
  --collect-all jsonschema \
  --collect-all referencing \
  --collect-all jsonschema_specifications \
  --collect-all rpds \
  --collect-all portalocker \
  --collect-all dotenv \
  --collect-all boto3 \
  --collect-all botocore \
  --collect-all s3transfer \
  --collect-all jmespath \
  --collect-all s3fs \
  --collect-all fsspec \
  --collect-all aiobotocore \
  --collect-all watchfiles \
  --collect-all httptools \
  --collect-all websockets \
  --collect-all h11 \
  --collect-all click \
  --collect-all pendulum \
  --collect-all rich \
  --collect-all coolname \
  --collect-all apprise \
  --collect-all dateparser \
  --collect-all tzlocal \
  --collect-all dateutil \
  --collect-all croniter \
  --collect-all alembic \
  --collect-all aiosqlite \
  --collect-all asyncpg \
  --collect-all greenlet \
  --collect-all packaging \
  --collect-all importlib_metadata \
  --collect-all importlib_resources \
  --collect-all typing_extensions \
  --collect-all toml \
  --collect-all tomlkit \
  --collect-all cloudpickle \
  --collect-all cachetools \
  --collect-all graphviz \
  --collect-all readchar \
  --collect-all humanize \
  --collect-all markdown \
  --collect-all jinja2 \
  --collect-all jinja2_humanize_extension \
  --collect-all ruamel \
  --collect-all ruamel.yaml \
  --collect-all kubernetes \
  --collect-all docker \
  --copy-metadata fastapi \
  --copy-metadata starlette \
  --copy-metadata uvicorn \
  --copy-metadata pydantic \
  --copy-metadata prefect \
  --copy-metadata pandas \
  --copy-metadata numpy \
  --copy-metadata pyarrow \
  --copy-metadata duckdb \
  --copy-metadata sqlalchemy \
  --copy-metadata psycopg2-binary \
  --copy-metadata aiohttp \
  --copy-metadata requests \
  --copy-metadata boto3 \
  --copy-metadata botocore \
  --copy-metadata s3fs \
  --copy-metadata fsspec \
  --copy-metadata shapely \
  --copy-metadata geopandas \
  --copy-metadata fiona \
  --copy-metadata pyproj \
  --copy-metadata jsonschema \
  --copy-metadata python-dotenv \
  --hidden-import multipart \
  --hidden-import dotenv \
  --hidden-import asyncpg \
  --hidden-import aiosqlite \
  --hidden-import watchfiles \
  --hidden-import httptools \
  --hidden-import websockets \
  --hidden-import uvicorn.logging \
  --hidden-import uvicorn.protocols \
  --hidden-import uvicorn.protocols.http \
  --hidden-import uvicorn.loops \
  --hidden-import prefect.engine \
  --hidden-import prefect.flow_runs \
  --hidden-import prefect.runtime \
  --hidden-import prefect.utilities \
  --hidden-import prefect.deployments \
  --hidden-import sqlalchemy.dialects.sqlite \
  --hidden-import sqlalchemy.dialects.sqlite.aiosqlite \
  --hidden-import sqlite3 \
  --hidden-import _sqlite3 \
  --hidden-import jinja2 \
  --hidden-import jinja2.environment \
  --hidden-import jinja2.loaders \
  --hidden-import jinja2.runtime \
  --hidden-import jinja2.sandbox \
  --hidden-import jinja2.ext \
  --hidden-import jinja2.lexer \
  --hidden-import jinja2.parser \
  --hidden-import jinja2.compiler \
  --hidden-import jinja2.nodes \
  --hidden-import jinja2.optimizer \
  --hidden-import jinja2.utils \
  --hidden-import jinja2.exceptions \
  --hidden-import jinja2.filters \
  --hidden-import jinja2.tests \
  --hidden-import jinja2_humanize_extension \
  --collect-submodules etlbuilder \
  ./scripts/etlbuilder/api/main.py

echo ""
echo "Build completed!"