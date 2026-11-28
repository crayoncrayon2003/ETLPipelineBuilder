import base64
import pytest
from unittest.mock import MagicMock, patch

from etlbuilder.core.infrastructure.secret import (
    MODIFIERS,
    extract_secret_references,
    read_secret,
    read_secret_in_dict,
    write_secret,
)


# ======================================================================
# Helpers
# ======================================================================

# resolver を省略したときに使われる既定リゾルバー (シングルトン) の patch 先
DEFAULT_RESOLVER = "etlbuilder.core.infrastructure.secret_resolver.secret_resolver"


def _resolver(values=None, side_effect=None):
    """
    read() が values の辞書から値を返すモックリゾルバーを作る。
    side_effect を指定した場合は read() がそれを送出する。
    """
    r = MagicMock()
    if side_effect is not None:
        r.read.side_effect = side_effect
    else:
        values = values or {}
        r.read.side_effect = lambda key, **kwargs: values.get(key)
    return r


# ======================================================================
# MODIFIERS
# ======================================================================
class TestModifiers:

    @pytest.mark.parametrize("name, value, expected", [
        ("base64",       "user:pass",                     base64.b64encode(b"user:pass").decode()),
        ("base64decode", base64.b64encode(b"hello").decode(), "hello"),
        ("urlencode",    "a b/c&d",                       "a%20b/c%26d"),
        ("strip",        "  padded  ",                    "padded"),
        ("upper",        "MixEd",                         "MIXED"),
        ("lower",        "MixEd",                         "mixed"),
    ])
    def test_each_modifier(self, name, value, expected):
        assert MODIFIERS[name](value) == expected

    def test_modifier_names(self):
        assert set(MODIFIERS) == {"base64", "base64decode", "urlencode", "strip", "upper", "lower"}


# ======================================================================
# extract_secret_references
# MCDC:
#   条件A: 文字列に ${secrets.xxx} が含まれるか
#   条件B: 修飾子 (|mod) が付いているか
# ======================================================================
class TestExtractSecretReferences:

    def test_a_false_no_reference(self):
        """A=False: 参照なし → 空リスト"""
        assert extract_secret_references("plain text") == []

    def test_a_true_b_false_single_reference_with_positions(self):
        """A=True × B=False: 参照1つ、位置を返す"""
        text = "Bearer ${secrets.env://TOKEN}"
        result = extract_secret_references(text)
        assert result == [("${secrets.env://TOKEN}", 7, len(text))]

    def test_a_true_b_true_reference_with_modifiers(self):
        """A=True × B=True: 修飾子付きの参照も全体を1つとして返す"""
        text = "${secrets.env://KEY|strip|base64}"
        assert extract_secret_references(text) == [(text, 0, len(text))]

    def test_multiple_references_in_order(self):
        text = "${secrets.env://USER}:${secrets.env://PASS}"
        result = extract_secret_references(text)
        assert [r[0] for r in result] == ["${secrets.env://USER}", "${secrets.env://PASS}"]
        assert result[0][1] == 0
        assert result[1][2] == len(text)

    def test_unclosed_reference_is_ignored(self):
        assert extract_secret_references("${secrets.env://KEY") == []

    def test_non_secrets_placeholder_is_ignored(self):
        assert extract_secret_references("${env.KEY} ${other}") == []


# ======================================================================
# read_secret
# MCDC:
#   条件C: param_value が str か
#   条件D: 参照が含まれるか
#   条件E: resolver.read() が None を返すか
#   条件F: 修飾子が既知か
#   条件G: resolver.read() が例外を送出するか
# ======================================================================
class TestReadSecret:

    @pytest.mark.parametrize("value", [123, 1.5, None, True, ["${secrets.env://X}"], {"k": "v"}])
    def test_c_false_non_str_returned_as_is(self, value):
        """C=False: str 以外はそのまま返し、resolver を呼ばない"""
        r = _resolver()
        assert read_secret(value, resolver=r) is value
        r.read.assert_not_called()

    def test_c_true_d_false_plain_string_returned_as_is(self):
        """C=True × D=False: 参照なしの文字列はそのまま"""
        r = _resolver()
        assert read_secret("no secrets here", resolver=r) == "no secrets here"
        r.read.assert_not_called()

    def test_d_true_whole_value_is_reference(self):
        """D=True × E=False: 値全体が参照"""
        r = _resolver({"env://TOKEN": "abc123"})
        assert read_secret("${secrets.env://TOKEN}", resolver=r) == "abc123"
        r.read.assert_called_once_with("env://TOKEN")

    def test_d_true_reference_embedded_in_text(self):
        r = _resolver({"env://TOKEN": "abc123"})
        assert read_secret("Bearer ${secrets.env://TOKEN}", resolver=r) == "Bearer abc123"

    def test_multiple_references_with_different_lengths(self):
        """後ろから置換するため、置換後の長さが違っても位置がずれない"""
        r = _resolver({"env://USER": "u", "env://PASS": "a-much-longer-password"})
        result = read_secret("${secrets.env://USER}:${secrets.env://PASS}@host", resolver=r)
        assert result == "u:a-much-longer-password@host"

    def test_non_str_resolved_value_is_stringified(self):
        r = _resolver({"env://PORT": 5432})
        assert read_secret("port=${secrets.env://PORT}", resolver=r) == "port=5432"

    def test_e_true_none_returns_none(self):
        """E=True: いずれかの参照が None → None"""
        r = _resolver({"env://USER": "u"})
        assert read_secret("${secrets.env://USER}:${secrets.env://MISSING}", resolver=r) is None

    def test_f_true_single_modifier(self):
        """F=True: 既知の修飾子を適用"""
        r = _resolver({"env://NAME": "alice"})
        assert read_secret("${secrets.env://NAME|upper}", resolver=r) == "ALICE"
        r.read.assert_called_once_with("env://NAME")

    def test_f_true_modifiers_applied_left_to_right(self):
        r = _resolver({"env://CRED": "  user:pass  "})
        result = read_secret("Basic ${secrets.env://CRED|strip|base64}", resolver=r)
        assert result == "Basic " + base64.b64encode(b"user:pass").decode()

    def test_f_false_unknown_modifier_raises(self):
        """F=False: 未知の修飾子 → RuntimeError（ラップされずにそのまま）"""
        r = _resolver({"env://NAME": "alice"})
        with pytest.raises(RuntimeError, match="Unknown modifier 'reverse' for secret 'env://NAME'"):
            read_secret("${secrets.env://NAME|reverse}", resolver=r)

    def test_g_true_resolver_exception_wrapped(self):
        """G=True: resolver の例外は RuntimeError にラップし、元の例外を __cause__ に残す"""
        original = KeyError("boom")
        r = _resolver(side_effect=original)
        with pytest.raises(RuntimeError, match="Failed to read secret 'env://KEY'") as exc_info:
            read_secret("${secrets.env://KEY}", resolver=r)
        assert exc_info.value.__cause__ is original

    def test_g_true_resolver_runtime_error_not_rewrapped(self):
        r = _resolver(side_effect=RuntimeError("resolver failed"))
        with pytest.raises(RuntimeError, match="^resolver failed$"):
            read_secret("${secrets.env://KEY}", resolver=r)

    def test_modifier_failure_wrapped(self):
        """修飾子の適用で例外が起きた場合も RuntimeError にラップする"""
        r = _resolver({"env://BAD": "not-base64!!"})
        with pytest.raises(RuntimeError, match="Failed to read secret 'env://BAD'"):
            read_secret("${secrets.env://BAD|base64decode}", resolver=r)

    def test_kwargs_passed_to_resolver(self):
        r = _resolver()
        r.read.side_effect = None
        r.read.return_value = "v"
        read_secret("${secrets.aws_secretsmanager://s}", resolver=r, region="ap-northeast-1")
        r.read.assert_called_once_with("aws_secretsmanager://s", region="ap-northeast-1")

    def test_default_resolver_used_when_none(self):
        default = _resolver({"env://K": "from-default"})
        with patch(DEFAULT_RESOLVER, default):
            assert read_secret("${secrets.env://K}") == "from-default"


# ======================================================================
# read_secret_in_dict
# MCDC:
#   条件H: 値の型 (str / dict / list / その他)
#   条件I: list の要素の型 (dict / str / その他)
# ======================================================================
class TestReadSecretInDict:

    def test_h_str_value_resolved(self):
        r = _resolver({"env://TOKEN": "abc"})
        assert read_secret_in_dict({"auth": "Bearer ${secrets.env://TOKEN}"}, resolver=r) == {
            "auth": "Bearer abc"
        }

    def test_h_dict_value_resolved_recursively(self):
        r = _resolver({"env://PASS": "pw"})
        params = {"db": {"conn": {"password": "${secrets.env://PASS}", "port": 5432}}}
        assert read_secret_in_dict(params, resolver=r) == {
            "db": {"conn": {"password": "pw", "port": 5432}}
        }

    def test_h_list_i_each_element_type(self):
        """H=list × I=dict/str/その他"""
        r = _resolver({"env://A": "a", "env://B": "b"})
        params = {"items": [{"k": "${secrets.env://A}"}, "${secrets.env://B}", 42, None]}
        assert read_secret_in_dict(params, resolver=r) == {
            "items": [{"k": "a"}, "b", 42, None]
        }

    @pytest.mark.parametrize("value", [1, 2.5, None, False])
    def test_h_other_value_as_is(self, value):
        r = _resolver()
        assert read_secret_in_dict({"v": value}, resolver=r) == {"v": value}
        r.read.assert_not_called()

    def test_input_dict_not_modified(self):
        r = _resolver({"env://A": "a"})
        params = {"x": "${secrets.env://A}", "nested": {"y": "${secrets.env://A}"}}
        read_secret_in_dict(params, resolver=r)
        assert params == {"x": "${secrets.env://A}", "nested": {"y": "${secrets.env://A}"}}

    def test_unresolved_reference_becomes_none(self):
        r = _resolver()
        assert read_secret_in_dict({"x": "${secrets.env://MISSING}"}, resolver=r) == {"x": None}

    def test_empty_dict(self):
        assert read_secret_in_dict({}, resolver=_resolver()) == {}

    def test_default_resolver_used_when_none(self):
        default = _resolver({"env://K": "v"})
        with patch(DEFAULT_RESOLVER, default):
            assert read_secret_in_dict({"k": "${secrets.env://K}"}) == {"k": "v"}


# ======================================================================
# write_secret
# MCDC:
#   条件J: secret_reference が str か
#   条件K: ${secrets.xxx} 形式か (直接参照か)
#   条件L: resolver.write() が例外を送出するか
# ======================================================================
class TestWriteSecret:

    def test_j_true_k_true_wrapped_reference_unwrapped(self):
        """J=True × K=True: ${secrets.xxx} の中身を resolver に渡す"""
        r = MagicMock()
        write_secret("${secrets.env://MY_VAR}", "value", resolver=r)
        r.write.assert_called_once_with("env://MY_VAR", "value")

    def test_j_true_k_false_direct_reference_passed_as_is(self):
        """J=True × K=False: 直接参照はそのまま渡す"""
        r = MagicMock()
        write_secret("env://MY_VAR", "value", resolver=r)
        r.write.assert_called_once_with("env://MY_VAR", "value")

    def test_reference_with_surrounding_text_passed_as_is(self):
        """全体一致しない文字列は直接参照として扱う"""
        r = MagicMock()
        write_secret("prefix ${secrets.env://X}", "value", resolver=r)
        r.write.assert_called_once_with("prefix ${secrets.env://X}", "value")

    def test_j_false_non_str_does_nothing(self):
        """J=False: str 以外は何もしない"""
        r = MagicMock()
        assert write_secret(123, "value", resolver=r) is None
        r.write.assert_not_called()

    def test_kwargs_passed_to_resolver(self):
        r = MagicMock()
        write_secret("aws_secretsmanager://s", "v", resolver=r, create_if_missing=True)
        r.write.assert_called_once_with("aws_secretsmanager://s", "v", create_if_missing=True)

    def test_l_true_resolver_exception_wrapped(self):
        """L=True: 例外は RuntimeError にラップし、元の例外を __cause__ に残す"""
        original = IOError("disk full")
        r = MagicMock()
        r.write.side_effect = original
        with pytest.raises(RuntimeError, match="Failed to write secret 'env://MY_VAR'") as exc_info:
            write_secret("${secrets.env://MY_VAR}", "value", resolver=r)
        assert exc_info.value.__cause__ is original

    def test_default_resolver_used_when_none(self):
        default = MagicMock()
        with patch(DEFAULT_RESOLVER, default):
            write_secret("env://K", "v")
        default.write.assert_called_once_with("env://K", "v")
