import os
from datetime import datetime, timezone

import pytest

from etlbuilder.core.infrastructure.storage_backends import LocalStorageBackend


@pytest.fixture
def backend():
    return LocalStorageBackend()


# =========================================================
# read_bytes / write_bytes / read_text / write_text
# MCDC:
#   条件A: ファイルが存在するか (read 系)
#   条件B: 親ディレクトリ部分があるか (write 系)
# =========================================================
class TestLocalReadWrite:

    def test_bytes_round_trip(self, backend, tmp_path):
        path = str(tmp_path / "data.bin")
        backend.write_bytes(path, b"\x00\x01binary")
        assert backend.read_bytes(path) == b"\x00\x01binary"

    def test_text_round_trip_utf8(self, backend, tmp_path):
        path = str(tmp_path / "data.txt")
        backend.write_text(path, "日本語テキスト")
        assert backend.read_text(path) == "日本語テキスト"

    def test_text_custom_encoding(self, backend, tmp_path):
        path = tmp_path / "sjis.txt"
        backend.write_text(str(path), "シフトJIS", encoding="shift_jis")
        assert path.read_bytes() == "シフトJIS".encode("shift_jis")
        assert backend.read_text(str(path), encoding="shift_jis") == "シフトJIS"

    def test_write_overwrites(self, backend, tmp_path):
        path = str(tmp_path / "f.txt")
        backend.write_text(path, "first")
        backend.write_text(path, "second")
        assert backend.read_text(path) == "second"

    @pytest.mark.parametrize("method, payload", [("write_bytes", b"x"), ("write_text", "x")])
    def test_b_true_creates_parent_dirs(self, backend, tmp_path, method, payload):
        """B=True: 親ディレクトリがなければ作る"""
        path = tmp_path / "a" / "b" / "c.dat"
        getattr(backend, method)(str(path), payload)
        assert path.is_file()

    @pytest.mark.parametrize("method, payload", [("write_bytes", b"x"), ("write_text", "x")])
    def test_b_false_no_parent_writes_to_cwd(self, backend, tmp_path, monkeypatch, method, payload):
        """B=False: ファイル名だけのパスはカレントディレクトリに書く"""
        monkeypatch.chdir(tmp_path)
        getattr(backend, method)("bare.dat", payload)
        assert (tmp_path / "bare.dat").is_file()

    @pytest.mark.parametrize("method", ["read_bytes", "read_text"])
    def test_a_false_missing_file_raises(self, backend, tmp_path, method):
        """A=False: ファイルがなければ FileNotFoundError"""
        with pytest.raises(FileNotFoundError, match="Local file not found"):
            getattr(backend, method)(str(tmp_path / "missing"))

    @pytest.mark.parametrize("method", ["read_bytes", "read_text"])
    def test_a_false_directory_raises(self, backend, tmp_path, method):
        """A=False: ディレクトリはファイルとして読めない"""
        with pytest.raises(FileNotFoundError):
            getattr(backend, method)(str(tmp_path))


# =========================================================
# exists / delete / get_size
# =========================================================
class TestLocalFileInfo:

    def test_exists(self, backend, tmp_path):
        f = tmp_path / "f.txt"
        f.write_text("x")
        assert backend.exists(str(f)) is True
        assert backend.exists(str(tmp_path)) is True
        assert backend.exists(str(tmp_path / "none")) is False

    def test_delete(self, backend, tmp_path):
        f = tmp_path / "f.txt"
        f.write_text("x")
        backend.delete(str(f))
        assert not f.exists()

    def test_delete_missing_raises(self, backend, tmp_path):
        with pytest.raises(FileNotFoundError):
            backend.delete(str(tmp_path / "none"))

    def test_delete_directory_raises(self, backend, tmp_path):
        with pytest.raises(FileNotFoundError):
            backend.delete(str(tmp_path))
        assert tmp_path.is_dir()

    def test_get_size(self, backend, tmp_path):
        f = tmp_path / "f.bin"
        f.write_bytes(b"12345")
        assert backend.get_size(str(f)) == 5

    def test_get_size_missing_raises(self, backend, tmp_path):
        with pytest.raises(FileNotFoundError):
            backend.get_size(str(tmp_path / "none"))


# =========================================================
# list_files
# MCDC:
#   条件C: パスがファイルか
#   条件D: パスがディレクトリか
# =========================================================
class TestLocalListFiles:

    def test_c_true_file_returns_itself(self, backend, tmp_path):
        f = tmp_path / "f.txt"
        f.write_text("x")
        assert backend.list_files(str(f)) == [str(f)]

    def test_d_true_directory_recursive_files_only(self, backend, tmp_path):
        (tmp_path / "sub" / "deep").mkdir(parents=True)
        (tmp_path / "empty").mkdir()
        files = [tmp_path / "a.txt", tmp_path / "sub" / "b.txt", tmp_path / "sub" / "deep" / "c.txt"]
        for f in files:
            f.write_text("x")
        assert sorted(backend.list_files(str(tmp_path))) == sorted(str(f) for f in files)

    def test_d_true_empty_directory(self, backend, tmp_path):
        assert backend.list_files(str(tmp_path)) == []

    def test_c_false_d_false_missing_raises(self, backend, tmp_path):
        with pytest.raises(FileNotFoundError, match="Path not found"):
            backend.list_files(str(tmp_path / "none"))


# =========================================================
# mkdir / is_dir
# MCDC (is_dir):
#   条件E: 実在するディレクトリか
#   条件F: 拡張子がないか
# =========================================================
class TestLocalDirectories:

    def test_mkdir_nested(self, backend, tmp_path):
        d = tmp_path / "x" / "y"
        backend.mkdir(str(d))
        assert d.is_dir()

    def test_mkdir_existing_ok(self, backend, tmp_path):
        backend.mkdir(str(tmp_path), exist_ok=True)
        assert tmp_path.is_dir()

    def test_mkdir_existing_not_ok_raises(self, backend, tmp_path):
        with pytest.raises(FileExistsError):
            backend.mkdir(str(tmp_path), exist_ok=False)

    def test_e_true_existing_directory(self, backend, tmp_path):
        d = tmp_path / "dir.with.dots"
        d.mkdir()
        assert backend.is_dir(str(d)) is True

    def test_e_false_f_true_missing_path_without_extension(self, backend, tmp_path):
        """E=False × F=True: 存在しなくても拡張子がなければディレクトリとみなす"""
        assert backend.is_dir(str(tmp_path / "future_dir")) is True

    def test_e_false_f_false_path_with_extension(self, backend, tmp_path):
        assert backend.is_dir(str(tmp_path / "file.csv")) is False

    def test_existing_file_with_extension(self, backend, tmp_path):
        f = tmp_path / "f.txt"
        f.write_text("x")
        assert backend.is_dir(str(f)) is False


# =========================================================
# rename / stat
# =========================================================
class TestLocalRenameStat:

    def test_rename(self, backend, tmp_path):
        src = tmp_path / "old.txt"
        src.write_text("content")
        dst = tmp_path / "new.txt"
        backend.rename(str(src), str(dst))
        assert not src.exists()
        assert dst.read_text() == "content"

    def test_rename_missing_raises(self, backend, tmp_path):
        with pytest.raises(FileNotFoundError):
            backend.rename(str(tmp_path / "none"), str(tmp_path / "x"))

    def test_stat(self, backend, tmp_path):
        f = tmp_path / "f.bin"
        f.write_bytes(b"abc")
        st = os.stat(f)
        result = backend.stat(str(f))
        assert set(result) == {"size", "last_modified", "mode", "uid", "gid"}
        assert result["size"] == 3
        assert result["mode"] == st.st_mode
        assert result["uid"] == st.st_uid
        assert result["gid"] == st.st_gid
        assert result["last_modified"] == datetime.fromtimestamp(st.st_mtime, tz=timezone.utc)
        assert result["last_modified"].tzinfo is timezone.utc

    def test_stat_missing_raises(self, backend, tmp_path):
        with pytest.raises(FileNotFoundError):
            backend.stat(str(tmp_path / "none"))
