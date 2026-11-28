import importlib
import os
import subprocess
import sys

import pytest
from unittest.mock import patch
from fastapi.testclient import TestClient

import etlbuilder.api.main
from etlbuilder.api.main import app


@pytest.fixture
def client():
    return TestClient(app)


# =========================================================
# アプリの基本情報とルートエンドポイント
# =========================================================
class TestApp:

    def test_metadata(self):
        assert app.title == "ETL Framework API"
        assert app.version == "1.0.0"

    def test_root_status(self, client):
        response = client.get("/")
        assert response.status_code == 200
        assert response.json() == {"status": "ok", "message": "Welcome!"}


# =========================================================
# ルーターの登録
# =========================================================
class TestRouters:

    @pytest.mark.parametrize("method, path", [
        ("GET", "/api/v1/plugins/"),
        ("POST", "/api/v1/pipelines/run"),
        ("GET", "/api/v1/schemas/pipeline-definition"),
        ("POST", "/api/v1/proxy/controlled_service"),
        ("POST", "/api/v1/proxy/configured_service/{config_name}"),
    ])
    def test_route_registered_under_api_v1(self, method, path):
        routes = {(m, r.path) for r in app.routes for m in getattr(r, "methods", set())}
        assert (method, path) in routes

    def test_no_route_outside_api_v1_except_root_and_docs(self):
        allowed = {"/", "/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc"}
        for r in app.routes:
            assert r.path in allowed or r.path.startswith("/api/v1/"), r.path

    def test_unknown_path_404(self, client):
        assert client.get("/api/v2/plugins/").status_code == 404


# =========================================================
# CORS
# MCDC:
#   条件A: Origin が許可リストにあるか
# =========================================================
class TestCors:

    @pytest.mark.parametrize("origin", ["http://localhost:5173", "http://127.0.0.1:5173"])
    def test_a_true_allowed_origin(self, client, origin):
        response = client.options(
            "/",
            headers={"Origin": origin, "Access-Control-Request-Method": "POST"},
        )
        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == origin
        assert response.headers["access-control-allow-credentials"] == "true"

    @pytest.mark.parametrize("origin", ["http://evil.example", "http://localhost:3000"])
    def test_a_false_disallowed_origin(self, client, origin):
        response = client.options(
            "/",
            headers={"Origin": origin, "Access-Control-Request-Method": "POST"},
        )
        assert response.status_code == 400
        assert "access-control-allow-origin" not in response.headers

    def test_simple_request_from_allowed_origin(self, client):
        response = client.get("/", headers={"Origin": "http://localhost:5173"})
        assert response.headers["access-control-allow-origin"] == "http://localhost:5173"


# =========================================================
# 起動
# プロジェクトのモジュールは `pip install -e .` によって読み込める前提で、
# main.py 自身は sys.path を変更しない。
# =========================================================
BACKEND_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MAIN_PY = os.path.join(BACKEND_DIR, "scripts", "etlbuilder", "api", "main.py")


class TestStartup:

    def test_main_does_not_modify_sys_path(self):
        before = list(sys.path)
        importlib.reload(etlbuilder.api.main)
        assert sys.path == before

    def test_starts_without_pythonpath_from_any_directory(self, tmp_path):
        """PYTHONPATH なし、backend 以外のカレントディレクトリから main.py を読み込める"""
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        code = (
            "import runpy; "
            f"ns = runpy.run_path({MAIN_PY!r}, run_name='not_main'); "
            "print(ns['app'].title)"
        )
        result = subprocess.run(
            [sys.executable, "-c", code], cwd=tmp_path, env=env,
            capture_output=True, text=True, timeout=120,
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip().splitlines()[-1] == "ETL Framework API"


# =========================================================
# run_server
# uvicorn.run はモックにし、実際にはサーバーを起動しない。
# MCDC:
#   条件C: PyInstaller の実行ファイルとして動いているか (sys.frozen)
# =========================================================
class TestRunServer:

    def test_c_false_source_uses_reload(self, monkeypatch):
        """C=False: ソースから起動したときは、import 文字列と reload=True で起動する"""
        monkeypatch.delattr(sys, "frozen", raising=False)
        with patch("etlbuilder.api.main.uvicorn.run") as mock_run:
            etlbuilder.api.main.run_server()
        mock_run.assert_called_once_with("etlbuilder.api.main:app", host="127.0.0.1", port=8000, reload=True)

    def test_c_true_frozen_runs_app_without_reload(self, monkeypatch):
        """C=True: 実行ファイルでは reload を使わず、読み込み済みの app をそのまま起動する"""
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        with patch("etlbuilder.api.main.uvicorn.run") as mock_run:
            etlbuilder.api.main.run_server()
        mock_run.assert_called_once_with(etlbuilder.api.main.app, host="127.0.0.1", port=8000)
        assert "reload" not in mock_run.call_args.kwargs
