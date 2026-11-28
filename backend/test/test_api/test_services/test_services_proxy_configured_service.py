import os
import tempfile
import json
import pytest
from unittest.mock import patch, MagicMock, call

from etlbuilder.api.services.proxy_configured_service import process_configured_request
from etlbuilder.api.schemas.pipeline import PipelineDefinition, PipelineNode, PipelineEdge
from etlbuilder.core.data_container.container import DataContainer, DataContainerStatus


# ======================================================================
# ヘルパー
# ======================================================================

def _make_pipeline_json(nodes, edges=None):
    """pipeline_dict を JSON 文字列で返すヘルパー"""
    return json.dumps({
        "name": "Test Pipeline",
        "nodes": nodes,
        "edges": edges or [],
    })

def _make_ok_container(metadata=None, primary_file="/mock/path/file.dat"):
    """正常終了の DataContainer モックを返すヘルパー"""
    c = MagicMock(spec=DataContainer)
    c.status = DataContainerStatus.SUCCESS
    c.metadata = metadata or {"mocked": True}
    c.get_primary_file_path.return_value = primary_file
    return c

def _make_error_container(errors=None):
    """ERROR ステータスの DataContainer モックを返すヘルパー"""
    c = MagicMock(spec=DataContainer)
    c.status = DataContainerStatus.ERROR
    # `errors or [...]` だと errors=[] (空リスト) が falsy で
    # デフォルト値に置き換わってしまうため is not None で判定する
    c.errors = errors if errors is not None else ["something went wrong"]
    return c

COMMON_ARGS = dict(
    body_bytes=b"test data",
    headers={"Authorization": "Bearer token"},
    project_root="/home/project",
    config_path="/mock/config.json",
)


# ======================================================================
# TestProcessConfiguredRequest
# ======================================================================
class TestProcessConfiguredRequest:

    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_process_configured_request_single_node(
        self, mock_execute_step, mock_read_text
    ):
        """単一ノードのパイプラインが正常に実行される"""
        node_id = "node1"
        plugin_name = "test_plugin"

        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": node_id, "plugin": plugin_name, "params": {}}]
        )
        mock_container = _make_ok_container()
        mock_execute_step.return_value = mock_container

        result = process_configured_request(**COMMON_ARGS)

        mock_read_text.assert_called_once_with(COMMON_ARGS["config_path"])
        mock_execute_step.assert_called_once()
        called_args = mock_execute_step.call_args[0][0]
        assert called_args["name"] == node_id
        assert called_args["plugin"] == plugin_name

        assert result["status"] == "ok"
        assert result["final_metadata"] == {"mocked": True}
        assert result["primary_file"] == "/mock/path/file.dat"

    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    def test_process_configured_request_with_edges(
        self, mock_read_text
    ):
        """エッジありの DAG で最終ノードの結果を返す"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[
                {"id": "node1", "plugin": "plugin1", "params": {}},
                {"id": "node2", "plugin": "plugin2", "params": {}},
            ],
            edges=[
                {"source_node_id": "node1", "target_node_id": "node2"}
            ],
        )
        container_node1 = _make_ok_container(metadata={"node": "1"}, primary_file="/mock/node1.dat")
        container_node2 = _make_ok_container(metadata={"node": "2"}, primary_file="/mock/node2.dat")

        # StepExecutor のインスタンスレベルでモックする
        # クラスレベルのパッチでは proxy_configured_service 内の
        # step_executor インスタンスに効かない場合があるため
        with patch("etlbuilder.api.services.proxy_configured_service.StepExecutor") as mock_executor_class:
            mock_instance = MagicMock()
            mock_instance.execute_step.side_effect = [container_node1, container_node2]
            mock_executor_class.return_value = mock_instance

            result = process_configured_request(**COMMON_ARGS)

            assert mock_instance.execute_step.call_count == 2
            assert result["status"] == "ok"
            assert result["final_metadata"] == {"node": "2"}
            assert result["primary_file"] == container_node2.get_primary_file_path()

    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_error_in_any_sink_fails_the_request(
        self, mock_execute_step, mock_read_text
    ):
        """複数シンクのうち1つでも失敗したら成功扱いにしない"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[
                {"id": "sink1", "plugin": "plugin1", "params": {}},
                {"id": "sink2", "plugin": "plugin2", "params": {}},
            ]
        )
        mock_execute_step.side_effect = [
            _make_error_container(errors=["sink1 failed"]),
            _make_ok_container(),
        ]

        with pytest.raises(RuntimeError, match="sink1 failed"):
            process_configured_request(**COMMON_ARGS)

    # ------------------------------------------------------------------
    # nodes が空のとき ValueError (早期バリデーション)
    # ------------------------------------------------------------------
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    def test_empty_nodes_raises_value_error(self, mock_read_text):
        """nodes=[] のとき ValueError を raise する"""
        mock_read_text.return_value = _make_pipeline_json(nodes=[])

        with pytest.raises(ValueError, match="nodes is empty"):
            process_configured_request(**COMMON_ARGS)

    # ------------------------------------------------------------------
    # final_container.status == ERROR のとき RuntimeError
    # ------------------------------------------------------------------
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_error_status_raises_runtime_error(self, mock_execute_step, mock_read_text):
        """プラグインが ERROR ステータスを返したとき RuntimeError を raise する"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "node1", "plugin": "plugin1", "params": {}}]
        )
        mock_execute_step.return_value = _make_error_container(errors=["plugin failed"])

        with pytest.raises(RuntimeError, match="plugin failed"):
            process_configured_request(**COMMON_ARGS)

    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_error_status_with_no_errors_list(self, mock_execute_step, mock_read_text):
        """ERROR ステータスで errors リストが空のとき 'unknown error' を含むメッセージ"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "node1", "plugin": "plugin1", "params": {}}]
        )
        mock_execute_step.return_value = _make_error_container(errors=[])

        with pytest.raises(RuntimeError, match="unknown error"):
            process_configured_request(**COMMON_ARGS)

    # ------------------------------------------------------------------
    # execute_step が None を返したとき RuntimeError
    # ------------------------------------------------------------------
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_none_result_raises_runtime_error(self, mock_execute_step, mock_read_text):
        """execute_step が None を返したとき RuntimeError を raise する"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "node1", "plugin": "plugin1", "params": {}}]
        )
        mock_execute_step.return_value = None

        with pytest.raises(RuntimeError, match="no result"):
            process_configured_request(**COMMON_ARGS)

    # ------------------------------------------------------------------
    # try/finally で一時ファイルが必ず削除される
    # ------------------------------------------------------------------
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_temp_file_deleted_on_success(self, mock_execute_step, mock_read_text):
        """正常終了後に一時ファイルが削除される"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "node1", "plugin": "plugin1", "params": {}}]
        )
        mock_execute_step.return_value = _make_ok_container()

        created_paths = []
        original_mkstemp = tempfile.mkstemp

        def capturing_mkstemp(**kwargs):
            fd, path = original_mkstemp(**kwargs)
            created_paths.append(path)
            return fd, path

        with patch("etlbuilder.api.services.proxy_configured_service.tempfile.mkstemp", side_effect=capturing_mkstemp):
            process_configured_request(**COMMON_ARGS)

        assert len(created_paths) == 1
        assert not os.path.exists(created_paths[0]), "一時ファイルが削除されていない"

    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_temp_file_deleted_on_exception(self, mock_execute_step, mock_read_text):
        """例外発生時も一時ファイルが削除される"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "node1", "plugin": "plugin1", "params": {}}]
        )
        mock_execute_step.side_effect = RuntimeError("unexpected error")

        created_paths = []
        original_mkstemp = tempfile.mkstemp

        def capturing_mkstemp(**kwargs):
            fd, path = original_mkstemp(**kwargs)
            created_paths.append(path)
            return fd, path

        with patch("etlbuilder.api.services.proxy_configured_service.tempfile.mkstemp", side_effect=capturing_mkstemp):
            with pytest.raises(RuntimeError, match="unexpected error"):
                process_configured_request(**COMMON_ARGS)

        assert len(created_paths) == 1
        assert not os.path.exists(created_paths[0]), "例外時も一時ファイルが削除されていない"

    # ------------------------------------------------------------------
    # リクエストごとにキャッシュが独立している (並行処理安全性)
    # ------------------------------------------------------------------
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_cache_is_independent_per_request(self, mock_execute_step, mock_read_text):
        """2回連続呼び出しでキャッシュが混在しない (グローバル状態がない)"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "node1", "plugin": "plugin1", "params": {}}]
        )
        container_first  = _make_ok_container(metadata={"req": "first"},  primary_file="/first.dat")
        container_second = _make_ok_container(metadata={"req": "second"}, primary_file="/second.dat")
        mock_execute_step.side_effect = [container_first, container_second]

        result1 = process_configured_request(**COMMON_ARGS)
        result2 = process_configured_request(**COMMON_ARGS)

        # 各リクエストが自分のコンテナ結果のみを返す
        assert result1["final_metadata"] == {"req": "first"}
        assert result2["final_metadata"] == {"req": "second"}
        assert result1["primary_file"] != result2["primary_file"]


def _unvalidated_pipeline_definition(**data):
    """PipelineDefinition の検証 (多重入力・循環の拒否) を飛ばして組み立てる"""
    return PipelineDefinition.model_construct(
        name=data["name"],
        nodes=[PipelineNode(**n) for n in data["nodes"]],
        edges=[PipelineEdge(**e) for e in data.get("edges", [])],
    )


# ======================================================================
# _submit_node の分岐
# MCDC:
#   条件A: node_id がキャッシュ済みか
#   条件B: 上流エッジが 2 本以上か
#   条件C: パラメータのキーに "path" / "_file" を含み、値が str か
#   条件D: project_root が指定されているか
# ======================================================================
class TestProcessConfiguredRequestBranches:

    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    def test_a_true_shared_upstream_executed_once(self, mock_read_text):
        """A=True: 2 つのシンクが同じ上流を持つとき、上流は 1 回だけ実行される"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[
                {"id": "src", "plugin": "p", "params": {}},
                {"id": "a", "plugin": "p", "params": {}},
                {"id": "b", "plugin": "p", "params": {}},
            ],
            edges=[
                {"source_node_id": "src", "target_node_id": "a"},
                {"source_node_id": "src", "target_node_id": "b"},
            ],
        )
        with patch("etlbuilder.api.services.proxy_configured_service.StepExecutor") as mock_executor_class:
            mock_instance = mock_executor_class.return_value
            mock_instance.execute_step.side_effect = lambda cfg, inputs: _make_ok_container(
                metadata={"node": cfg["name"]}
            )
            result = process_configured_request(**COMMON_ARGS)

        executed = [c.args[0]["name"] for c in mock_instance.execute_step.call_args_list]
        assert sorted(executed) == ["a", "b", "src"]
        assert result["final_metadata"] == {"node": "b"}

    @patch("etlbuilder.api.services.proxy_configured_service.PipelineDefinition", side_effect=_unvalidated_pipeline_definition)
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_b_true_multiple_incoming_edges_raises(self, mock_execute_step, mock_read_text, _mock_def):
        """B=True: 上流エッジが 2 本以上 → ValueError"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[
                {"id": "a", "plugin": "p", "params": {}},
                {"id": "b", "plugin": "p", "params": {}},
                {"id": "c", "plugin": "p", "params": {}},
            ],
            edges=[
                {"source_node_id": "a", "target_node_id": "c"},
                {"source_node_id": "b", "target_node_id": "c"},
            ],
        )
        with pytest.raises(ValueError, match="Node 'c' has 2 incoming edges"):
            process_configured_request(**COMMON_ARGS)
        mock_execute_step.assert_not_called()

    @pytest.mark.parametrize("project_root, base", [("/home/project", "/home/project"), (None, None)])
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_c_d_path_like_params_normalized(
        self, mock_execute_step, mock_read_text, project_root, base, tmp_path, monkeypatch
    ):
        """C=True × D=True/False: project_root がなければカレントディレクトリを基準に正規化する"""
        monkeypatch.chdir(tmp_path)
        base = base or str(tmp_path)
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "n1", "plugin": "p", "params": {
                "output_path": "out/result.csv",
                "schema_file": "conf/schema.json",
                "name": "relative/not_a_path",
                "retries": 3,
            }}]
        )
        mock_execute_step.return_value = _make_ok_container()

        process_configured_request(**{**COMMON_ARGS, "project_root": project_root})

        params = mock_execute_step.call_args.args[0]["params"]
        assert params["output_path"] == os.path.join(base, "out/result.csv")
        assert params["schema_file"] == os.path.join(base, "conf/schema.json")
        assert params["name"] == "relative/not_a_path"
        assert params["retries"] == 3

    @patch("etlbuilder.api.services.proxy_configured_service.PipelineDefinition", side_effect=_unvalidated_pipeline_definition)
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_no_sink_node_raises(self, mock_execute_step, mock_read_text, _mock_def):
        """どのノードもエッジの出発点 (= 循環) → ValueError"""
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[
                {"id": "a", "plugin": "p", "params": {}},
                {"id": "b", "plugin": "p", "params": {}},
            ],
            edges=[
                {"source_node_id": "a", "target_node_id": "b"},
                {"source_node_id": "b", "target_node_id": "a"},
            ],
        )
        with pytest.raises(ValueError, match="No sink node found"):
            process_configured_request(**COMMON_ARGS)
        mock_execute_step.assert_not_called()

    @patch("etlbuilder.api.services.proxy_configured_service.ensure_successful_result")
    @patch("etlbuilder.api.services.proxy_configured_service.storage_adapter.read_text")
    @patch("etlbuilder.api.services.proxy_configured_service.StepExecutor.execute_step")
    def test_no_final_container_raises(self, mock_execute_step, mock_read_text, _mock_ensure):
        """
        シンクの結果が None のまま残った場合 → RuntimeError。
        通常は ensure_successful_result が None を先に拒否するため、ここでは無効化して確かめる。
        """
        mock_read_text.return_value = _make_pipeline_json(
            nodes=[{"id": "n1", "plugin": "p", "params": {}}]
        )
        mock_execute_step.return_value = None
        with pytest.raises(RuntimeError, match="Pipeline execution returned no result"):
            process_configured_request(**COMMON_ARGS)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
