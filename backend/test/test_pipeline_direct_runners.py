import importlib.util
import os

import pytest
from unittest.mock import patch

from etlbuilder.core.data_container.container import DataContainer, DataContainerStatus
from etlbuilder.core.infrastructure.storage_adapter import storage_adapter

BACKEND_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNNERS = [f"run_pipeline_directly{i}" for i in range(1, 6)]
EXECUTE_STEP = "etlbuilder.core.pipeline.step_executor.StepExecutor.execute_step"
WRAPPED_MESSAGE = "An error occurred during pipeline execution."


def _load_runner(module_name):
    """backend/ 直下の実行スクリプトをファイルパスから読み込む"""
    path = os.path.join(BACKEND_DIR, f"{module_name}.py")
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _ok(name):
    container = DataContainer(status=DataContainerStatus.SUCCESS)
    container.add_file_path(f"memory://test/{name}.csv")
    return container


def _error(message="step failed"):
    container = DataContainer(status=DataContainerStatus.ERROR)
    container.add_error(message)
    return container


# ======================================================================
# run_pipeline_directly1〜5: 3 ステップを順に実行し、失敗したステップで止める
# StepExecutor.execute_step はモックにし、ダミーサーバーや外部への接続は使わない。
# MCDC:
#   条件A: 各ステップの結果が ERROR か (ステップ 1 / 2 / 3)
#   条件B: execute_step 自体が例外を送出するか
# ======================================================================
@pytest.mark.parametrize("module_name", RUNNERS)
class TestDirectRunners:

    def test_a_all_success(self, module_name):
        """A=全て False: 3 ステップとも実行し、例外を出さずに終わる"""
        module = _load_runner(module_name)
        with patch(EXECUTE_STEP, side_effect=[_ok("s1"), _ok("s2"), _ok("s3")]) as mock_execute:
            assert module.main() is None
        assert mock_execute.call_count == 3

    @pytest.mark.parametrize("failed_step", [1, 2, 3])
    def test_a_error_status_stops_at_failed_step(self, module_name, failed_step):
        """A=True: 失敗したステップで止まり、後続のステップは実行しない。呼び出し元には例外が伝わる"""
        module = _load_runner(module_name)
        results = [_ok(f"s{i}") for i in range(1, failed_step)] + [_error()]
        with patch(EXECUTE_STEP, side_effect=results) as mock_execute:
            with pytest.raises(Exception, match=WRAPPED_MESSAGE) as exc_info:
                module.main()
        assert mock_execute.call_count == failed_step
        assert str(exc_info.value.__context__) == f"Step {failed_step} failed, stopping pipeline execution."

    def test_b_execute_step_exception_wrapped(self, module_name):
        """B=True: execute_step の例外も同じメッセージの例外として伝わる"""
        module = _load_runner(module_name)
        original = RuntimeError("connection refused")
        with patch(EXECUTE_STEP, side_effect=original):
            with pytest.raises(Exception, match=WRAPPED_MESSAGE) as exc_info:
                module.main()
        assert exc_info.value.__context__ is original


# ======================================================================
# run_pipeline_directly5: 成功しても失敗しても finally で memory:// を解放する
# ======================================================================
class TestDirectRunner5MemoryCleanup:

    PREFIX = "memory://run_pipeline_directly5/"

    @pytest.fixture
    def memory(self):
        storage_adapter.write_bytes(b"x", self.PREFIX + "leftover.csv")
        storage_adapter.write_bytes(b"x", "memory://other_run/keep.csv")
        yield
        storage_adapter.clear_memory(self.PREFIX)
        storage_adapter.clear_memory("memory://other_run/")

    def test_cleared_on_success(self, memory):
        module = _load_runner("run_pipeline_directly5")
        with patch(EXECUTE_STEP, side_effect=[_ok("s1"), _ok("s2"), _ok("s3")]):
            module.main()
        assert storage_adapter.exists(self.PREFIX + "leftover.csv") is False
        assert storage_adapter.exists("memory://other_run/keep.csv") is True

    def test_cleared_on_failure(self, memory):
        module = _load_runner("run_pipeline_directly5")
        with patch(EXECUTE_STEP, side_effect=[_ok("s1"), _error()]):
            with pytest.raises(Exception, match=WRAPPED_MESSAGE):
                module.main()
        assert storage_adapter.exists(self.PREFIX + "leftover.csv") is False
        assert storage_adapter.exists("memory://other_run/keep.csv") is True
