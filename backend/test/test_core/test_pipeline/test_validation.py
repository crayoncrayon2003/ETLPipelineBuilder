from types import SimpleNamespace

import pytest

from etlbuilder.core.pipeline.validation import validate_pipeline_graph


def _nodes(*ids):
    return [SimpleNamespace(id=i) for i in ids]


def _edges(*pairs):
    return [SimpleNamespace(source_node_id=s, target_node_id=t) for s, t in pairs]


# =========================================================
# validate_pipeline_graph
# MCDC:
#   条件A: ノードが 1 つ以上あるか
#   条件B: ノード ID が重複しているか
#   条件C: エッジの接続元が存在するか
#   条件D: エッジの接続先が存在するか
#   条件E: 同じノードへの入力エッジが 2 本以上か
#   条件F: 循環があるか
# =========================================================
class TestValidatePipelineGraph:

    def test_a_false_no_nodes(self):
        with pytest.raises(ValueError, match="at least one node"):
            validate_pipeline_graph([], [])

    def test_b_true_duplicate_ids_sorted_in_message(self):
        with pytest.raises(ValueError, match=r"Duplicate node IDs are not allowed: \['a', 'b'\]"):
            validate_pipeline_graph(_nodes("b", "a", "b", "a", "c"), [])

    def test_c_false_unknown_source(self):
        with pytest.raises(ValueError, match="unknown source node 'ghost'"):
            validate_pipeline_graph(_nodes("a"), _edges(("ghost", "a")))

    def test_d_false_unknown_target(self):
        with pytest.raises(ValueError, match="unknown target node 'ghost'"):
            validate_pipeline_graph(_nodes("a"), _edges(("a", "ghost")))

    def test_e_true_multiple_incoming_edges(self):
        with pytest.raises(ValueError, match=r"Node 'c' has 2 incoming edges \(from \['a', 'b'\]\)"):
            validate_pipeline_graph(_nodes("a", "b", "c"), _edges(("a", "c"), ("b", "c")))

    def test_f_true_two_node_cycle(self):
        with pytest.raises(ValueError, match=r"circular dependency involving nodes: \['a', 'b'\]"):
            validate_pipeline_graph(_nodes("a", "b"), _edges(("a", "b"), ("b", "a")))

    def test_f_true_self_loop(self):
        with pytest.raises(ValueError, match=r"circular dependency involving nodes: \['a'\]"):
            validate_pipeline_graph(_nodes("a"), _edges(("a", "a")))

    def test_f_true_cycle_with_independent_node(self):
        """循環に含まれないノードはメッセージに含めない"""
        with pytest.raises(ValueError, match=r"involving nodes: \['b', 'c'\]$"):
            validate_pipeline_graph(_nodes("a", "b", "c"), _edges(("b", "c"), ("c", "b")))

    @pytest.mark.parametrize("nodes, edges", [
        (_nodes("a"), []),
        (_nodes("a", "b", "c"), []),
        (_nodes("a", "b", "c"), _edges(("a", "b"), ("b", "c"))),
        (_nodes("src", "x", "y"), _edges(("src", "x"), ("src", "y"))),
        (_nodes("c", "b", "a"), _edges(("a", "b"), ("b", "c"))),
    ])
    def test_valid_graphs(self, nodes, edges):
        """単独ノード、独立ノード、直列、分岐、宣言順と逆向きの直列はすべて受け付ける"""
        assert validate_pipeline_graph(nodes, edges) is None

    def test_accepts_iterables(self):
        validate_pipeline_graph(iter(_nodes("a", "b")), iter(_edges(("a", "b"))))
