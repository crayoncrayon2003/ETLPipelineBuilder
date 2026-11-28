#!/usr/bin/env bash
set -e

# Run from the directory that contains this script so that relative paths
# (env/, requirements.txt, dist/, build/) resolve the same way wherever it is started from.
cd "$(dirname "$0")"

# The backend targets Python 3.9 (AWS Glue Python Shell). Use python3.9 when it is on PATH;
# otherwise create the virtual environment with uv, which can provide Python 3.9 itself.
# --seed installs pip into the uv-created environment, which the steps below rely on.
if [ ! -d "env" ]; then
    if command -v python3.9 >/dev/null 2>&1; then
        python3.9 -m venv env
    elif command -v uv >/dev/null 2>&1; then
        uv venv env --python 3.9 --seed
    else
        echo "Python 3.9 was not found. Install python3.9, or install uv to provide it." >&2
        exit 1
    fi
fi

source env/bin/activate

pip install --upgrade pip setuptools wheel
python install_requirements.py

pip install -e .

rm -rf dist/
rm -rf build/
pip install build
python -m build
