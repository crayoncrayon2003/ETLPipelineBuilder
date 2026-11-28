from datetime import datetime, timedelta, timezone

import pytest

from etlbuilder.core.infrastructure.storage_backends import MemoryStorageBackend

P = "memory://run1/step1.csv"


@pytest.fixture
def backend():
    return MemoryStorageBackend()


# =========================================================
# read / write
# MCDC:
#   条件A: キーが存在するか (read 系)
# =========================================================
class TestMemoryReadWrite:

    def test_bytes_round_trip(self, backend):
        backend.write_bytes(P, b"\x00binary")
        assert backend.read_bytes(P) == b"\x00binary"

    def test_text_round_trip(self, backend):
        backend.write_text(P, "日本語")
        assert backend.read_text(P) == "日本語"

    def test_text_stored_as_encoded_bytes(self, backend):
        backend.write_text(P, "シフトJIS", encoding="shift_jis")
        assert backend.read_bytes(P) == "シフトJIS".encode("shift_jis")
        assert backend.read_text(P, encoding="shift_jis") == "シフトJIS"

    def test_bytes_readable_as_text(self, backend):
        backend.write_bytes(P, "abc".encode("utf-8"))
        assert backend.read_text(P) == "abc"

    def test_overwrite(self, backend):
        backend.write_bytes(P, b"first")
        backend.write_bytes(P, b"second")
        assert backend.read_bytes(P) == b"second"

    @pytest.mark.parametrize("method", ["read_bytes", "read_text"])
    def test_a_false_missing_raises(self, backend, method):
        with pytest.raises(FileNotFoundError, match="Memory path not found"):
            getattr(backend, method)(P)

    def test_instances_do_not_share_store(self):
        a, b = MemoryStorageBackend(), MemoryStorageBackend()
        a.write_bytes(P, b"x")
        assert b.exists(P) is False


# =========================================================
# exists / delete / get_size
# =========================================================
class TestMemoryFileInfo:

    def test_exists(self, backend):
        assert backend.exists(P) is False
        backend.write_bytes(P, b"x")
        assert backend.exists(P) is True

    def test_delete(self, backend):
        backend.write_bytes(P, b"x")
        backend.delete(P)
        assert backend.exists(P) is False

    def test_delete_missing_raises(self, backend):
        with pytest.raises(FileNotFoundError):
            backend.delete(P)

    def test_get_size(self, backend):
        backend.write_text(P, "あ")  # UTF-8 で 3 バイト
        assert backend.get_size(P) == 3

    def test_get_size_missing_raises(self, backend):
        with pytest.raises(FileNotFoundError):
            backend.get_size(P)


# =========================================================
# list_files
# MCDC:
#   条件B: path が "/" で終わるか
# =========================================================
class TestMemoryListFiles:

    @pytest.fixture
    def filled(self, backend):
        for key in [
            "memory://run1/a.csv",
            "memory://run1/sub/b.csv",
            "memory://run10/c.csv",
            "memory://run2/d.csv",
        ]:
            backend.write_bytes(key, b"x")
        return backend

    @pytest.mark.parametrize("path", ["memory://run1", "memory://run1/"])
    def test_b_both_forms_list_same_prefix(self, filled, path):
        """B=False/True: 末尾 "/" の有無にかかわらず同じ結果。run10 は含まない"""
        assert sorted(filled.list_files(path)) == ["memory://run1/a.csv", "memory://run1/sub/b.csv"]

    def test_no_match_returns_empty(self, filled):
        assert filled.list_files("memory://none") == []

    def test_exact_key_is_not_listed(self, filled):
        """キーそのものを指定してもプレフィックス扱いなので含まれない"""
        assert filled.list_files("memory://run1/a.csv") == []


# =========================================================
# mkdir / is_dir / rename / stat
# =========================================================
class TestMemoryOtherOperations:

    def test_mkdir_is_noop(self, backend):
        backend.mkdir("memory://dir", exist_ok=False)
        assert backend.list_files("memory://") == []
        assert backend.exists("memory://dir") is False

    @pytest.mark.parametrize("path", ["memory://dir", "memory://dir/", P])
    def test_is_dir_always_false(self, backend, path):
        backend.write_bytes(P, b"x")
        assert backend.is_dir(path) is False

    def test_rename(self, backend):
        backend.write_bytes(P, b"content")
        backend.rename(P, "memory://run1/renamed.csv")
        assert backend.exists(P) is False
        assert backend.read_bytes("memory://run1/renamed.csv") == b"content"

    def test_rename_overwrites_destination(self, backend):
        backend.write_bytes(P, b"new")
        backend.write_bytes("memory://dst", b"old")
        backend.rename(P, "memory://dst")
        assert backend.read_bytes("memory://dst") == b"new"

    def test_rename_missing_raises(self, backend):
        with pytest.raises(FileNotFoundError):
            backend.rename(P, "memory://dst")

    def test_stat(self, backend):
        backend.write_bytes(P, b"12345")
        before = datetime.now(tz=timezone.utc)
        result = backend.stat(P)
        assert result["size"] == 5
        assert result["content_type"] is None
        assert result["etag"] is None
        assert result["storage_class"] == "MEMORY"
        assert result["last_modified"].tzinfo is timezone.utc
        assert before - timedelta(seconds=1) <= result["last_modified"] <= datetime.now(tz=timezone.utc)

    def test_stat_missing_raises(self, backend):
        with pytest.raises(FileNotFoundError):
            backend.stat(P)


# =========================================================
# clear
# MCDC:
#   条件C: prefix が指定されているか
# =========================================================
class TestMemoryClear:

    def test_c_false_clears_all(self, backend):
        backend.write_bytes("memory://a/1", b"x")
        backend.write_bytes("memory://b/2", b"x")
        backend.clear()
        assert backend.list_files("memory://") == []

    def test_c_true_clears_only_prefix(self, backend):
        backend.write_bytes("memory://a/1", b"x")
        backend.write_bytes("memory://a/2", b"x")
        backend.write_bytes("memory://b/3", b"x")
        backend.clear("memory://a/")
        assert backend.list_files("memory://") == ["memory://b/3"]

    def test_c_true_no_match_keeps_all(self, backend):
        backend.write_bytes("memory://a/1", b"x")
        backend.clear("memory://zzz/")
        assert backend.exists("memory://a/1") is True

    def test_clear_empty_store(self, backend):
        backend.clear()
        backend.clear("memory://a/")
        assert backend.list_files("memory://") == []
