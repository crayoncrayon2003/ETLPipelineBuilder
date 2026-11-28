import asyncio
import importlib.util
import json
import os

import pytest
from fastapi import BackgroundTasks
from unittest.mock import patch

from etlbuilder.api.routers.pipelines import run_pipeline
from etlbuilder.api.schemas.pipeline import PipelineDefinition
from etlbuilder.core.data_container.container import DataContainer, DataContainerStatus
from etlbuilder.core.pipeline.step_executor import StepExecutor


def test_library_dictionary_call_interface_is_unchanged():
    expected = DataContainer(status=DataContainerStatus.SUCCESS)
    step_config = {
        "name": "node1",
        "plugin": "user_plugin",
        "params": {"output_path": "memory://run/output.csv"},
    }

    with patch(
        "etlbuilder.core.plugin_manager.manager.framework_manager.call_plugin_execute",
        return_value=expected,
    ) as mock_execute:
        result = StepExecutor().execute_step(step_config, inputs={})

    assert result is expected
    mock_execute.assert_called_once_with(
        plugin_name="user_plugin",
        params={"output_path": "memory://run/output.csv"},
        inputs={},
    )


def test_api_body_interface_is_unchanged():
    pipeline = PipelineDefinition(
        name="API pipeline",
        nodes=[{"id": "node1", "plugin": "user_plugin", "params": {}}],
        edges=[],
    )
    background_tasks = BackgroundTasks()

    response = asyncio.run(run_pipeline(pipeline, background_tasks))

    assert response == {
        "message": "Immediate pipeline execution started.",
        "pipeline_name": "API pipeline",
    }
    assert len(background_tasks.tasks) == 1


BACKEND_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load_runner(module_name):
    """backend/ 直下の実行スクリプトをファイルパスから読み込む"""
    path = os.path.join(BACKEND_DIR, f"{module_name}.py")
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("module_name", ["run_pipeline_with_parameter_file1"])
def test_file_runner_propagates_failed_step(module_name, tmp_path, monkeypatch):
    """Both public file runners keep their IF and propagate ETL failure."""
    module = _load_runner(module_name)
    config_path = tmp_path / "pipeline.json"
    config_path.write_text(
        json.dumps(
            {
                "name": "failing pipeline",
                "nodes": [
                    {
                        "id": "node1",
                        "plugin": "user_plugin",
                        "params": {},
                    }
                ],
                "edges": [],
            }
        ),
        encoding="utf-8",
    )

    failed = DataContainer(status=DataContainerStatus.ERROR)
    failed.add_error("user plugin failed")
    monkeypatch.setattr(
        module,
        "execute_step_batch_task",
        lambda *args, **kwargs: failed,
    )

    with pytest.raises(RuntimeError, match="user plugin failed"):
        module.run_pipeline_from_file(str(config_path), fail_stop=True)


@pytest.mark.parametrize("module_name", ["run_pipeline_with_parameter_file1"])
def test_file_runner_resolves_relative_paths_from_current_directory(module_name, tmp_path, monkeypatch):
    """パラメータの相対パスは、実行したときのカレントディレクトリを基準に解釈する。それ以外の値は変えない"""
    module = _load_runner(module_name)
    work_dir = tmp_path / "backend"
    work_dir.mkdir()
    monkeypatch.chdir(work_dir)
    config_path = tmp_path / "pipeline.json"
    config_path.write_text(
        json.dumps({
            "name": "relative paths",
            "nodes": [{
                "id": "node1",
                "plugin": "user_plugin",
                "params": {
                    "output_path": "../test/data/out.csv",
                    "query_file": "sql/q.sql",
                    "remote_path": "s3://bucket/key.csv",
                    "name": "relative/not_a_path",
                },
            }],
            "edges": [],
        }),
        encoding="utf-8",
    )
    captured = {}

    def fake_execute(step_name, plugin_name, params, inputs=None):
        captured.update(params)
        return DataContainer(status=DataContainerStatus.SUCCESS)

    monkeypatch.setattr(module, "execute_step_batch_task", fake_execute)
    module.run_pipeline_from_file(str(config_path), fail_stop=True)

    # normalize_path は ".." を畳まずに結合するため、指す場所を os.path.normpath で比べる
    assert os.path.normpath(captured["output_path"]) == str(tmp_path / "test" / "data" / "out.csv")
    assert os.path.normpath(captured["query_file"]) == str(work_dir / "sql" / "q.sql")
    assert captured["remote_path"] == "s3://bucket/key.csv"
    assert captured["name"] == "relative/not_a_path"


# ======================================================================
# run_pipeline_from_file の実行順序と fail_stop
# execute_step_batch_task をモックにし、実際のプラグインは動かさない。
# MCDC:
#   条件A: fail_stop
#   条件B: ステップの結果が成功か
# ======================================================================
def _write_config(tmp_path, nodes, edges):
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps({"name": "p", "nodes": nodes, "edges": edges}), encoding="utf-8")
    return str(path)


def _recording_execute(results=None):
    calls = []

    def fake_execute(step_name, plugin_name, params, inputs=None):
        calls.append((step_name, dict(inputs or {})))
        status = (results or {}).get(step_name, DataContainerStatus.SUCCESS)
        container = DataContainer(status=status)
        container.metadata["step"] = step_name
        return container

    return calls, fake_execute


def test_file_runner_runs_upstream_first_and_shared_upstream_once(tmp_path, monkeypatch):
    module = _load_runner("run_pipeline_with_parameter_file1")
    calls, fake_execute = _recording_execute()
    monkeypatch.setattr(module, "execute_step_batch_task", fake_execute)
    config = _write_config(
        tmp_path,
        [{"id": nid, "plugin": "p", "params": {}} for nid in ("x", "y", "src")],
        [{"source_node_id": "src", "target_node_id": "x"},
         {"source_node_id": "src", "target_node_id": "y"}],
    )

    module.run_pipeline_from_file(config, fail_stop=True)

    assert [name for name, _ in calls] == ["src", "x", "y"]
    assert calls[0][1] == {}
    assert calls[1][1]["input_data"].metadata["step"] == "src"
    assert calls[2][1]["input_data"] is calls[1][1]["input_data"]


def test_file_runner_a_false_b_false_continues(tmp_path, monkeypatch):
    """A=False × B=False: 失敗したステップがあっても止まらず、下流に結果を渡す"""
    module = _load_runner("run_pipeline_with_parameter_file1")
    calls, fake_execute = _recording_execute({"a": DataContainerStatus.ERROR})
    monkeypatch.setattr(module, "execute_step_batch_task", fake_execute)
    config = _write_config(
        tmp_path,
        [{"id": "a", "plugin": "p", "params": {}}, {"id": "b", "plugin": "p", "params": {}}],
        [{"source_node_id": "a", "target_node_id": "b"}],
    )

    module.run_pipeline_from_file(config, fail_stop=False)

    assert [name for name, _ in calls] == ["a", "b"]
    assert calls[1][1]["input_data"].status == DataContainerStatus.ERROR


def test_file_runner_a_true_b_false_stops_before_downstream(tmp_path, monkeypatch):
    """A=True × B=False: 失敗したステップで止まり、下流は実行しない"""
    module = _load_runner("run_pipeline_with_parameter_file1")
    calls, fake_execute = _recording_execute({"a": DataContainerStatus.ERROR})
    monkeypatch.setattr(module, "execute_step_batch_task", fake_execute)
    config = _write_config(
        tmp_path,
        [{"id": "a", "plugin": "p", "params": {}}, {"id": "b", "plugin": "p", "params": {}}],
        [{"source_node_id": "a", "target_node_id": "b"}],
    )

    with pytest.raises(RuntimeError, match="Step 'a' failed"):
        module.run_pipeline_from_file(config, fail_stop=True)
    assert [name for name, _ in calls] == ["a"]
