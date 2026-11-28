import builtins
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import botocore.exceptions
import pytest

from etlbuilder.core.infrastructure.storage_backends import S3StorageBackend

PATH = "s3://my-bucket/dir/file.csv"


@pytest.fixture
def backend():
    return S3StorageBackend()


@pytest.fixture
def s3_client():
    """boto3.client('s3') が返すクライアントをモックにする"""
    client = MagicMock()
    with patch("boto3.client", return_value=client) as factory:
        client.factory = factory
        yield client


@pytest.fixture
def s3fs_fs():
    """s3fs.S3FileSystem() が返すファイルシステムをモックにする"""
    fs = MagicMock()
    with patch("s3fs.S3FileSystem", return_value=fs):
        yield fs


def _block_import(name):
    """指定したモジュールの import だけを ImportError にする"""
    real_import = builtins.__import__

    def fake_import(mod, *args, **kwargs):
        if mod == name or mod.startswith(name + "."):
            raise ImportError(f"No module named '{mod}'")
        return real_import(mod, *args, **kwargs)

    return patch("builtins.__import__", side_effect=fake_import)


# =========================================================
# 遅延 import と未インストール時のエラー
# =========================================================
class TestS3LazyImport:

    def test_s3_client_uses_boto3(self, backend, s3_client):
        assert backend._s3_client() is s3_client
        s3_client.factory.assert_called_once_with("s3")

    def test_s3fs_uses_s3filesystem(self, backend, s3fs_fs):
        assert backend._s3fs() is s3fs_fs

    def test_s3_client_without_boto3_raises(self, backend):
        with _block_import("boto3"):
            with pytest.raises(ImportError, match="boto3 is required for S3 operations"):
                backend._s3_client()

    def test_s3fs_without_s3fs_raises(self, backend):
        with _block_import("s3fs"):
            with pytest.raises(ImportError, match="s3fs is required"):
                backend._s3fs()

    def test_exists_without_boto3_raises(self, backend):
        with _block_import("boto3"):
            with pytest.raises(ImportError, match="boto3 is required for checking existence"):
                backend.exists(PATH)


# =========================================================
# read / write (s3fs 経由)
# =========================================================
class TestS3ReadWrite:

    def test_read_bytes(self, backend, s3fs_fs):
        s3fs_fs.open.return_value.__enter__.return_value.read.return_value = b"data"
        assert backend.read_bytes(PATH) == b"data"
        s3fs_fs.open.assert_called_once_with(PATH, "rb")

    def test_write_bytes(self, backend, s3fs_fs):
        backend.write_bytes(PATH, b"data")
        s3fs_fs.open.assert_called_once_with(PATH, "wb")
        s3fs_fs.open.return_value.__enter__.return_value.write.assert_called_once_with(b"data")

    def test_read_text(self, backend, s3fs_fs):
        s3fs_fs.open.return_value.__enter__.return_value.read.return_value = "text"
        assert backend.read_text(PATH, encoding="shift_jis") == "text"
        s3fs_fs.open.assert_called_once_with(PATH, "r", encoding="shift_jis")

    def test_write_text(self, backend, s3fs_fs):
        backend.write_text(PATH, "text")
        s3fs_fs.open.assert_called_once_with(PATH, "w", encoding="utf-8")
        s3fs_fs.open.return_value.__enter__.return_value.write.assert_called_once_with("text")


# =========================================================
# exists
# MCDC:
#   条件A: head_object が ClientError を送出するか
# =========================================================
class TestS3Exists:

    def test_a_false_object_exists(self, backend, s3_client):
        assert backend.exists(PATH) is True
        s3_client.head_object.assert_called_once_with(Bucket="my-bucket", Key="dir/file.csv")

    def test_a_true_object_missing(self, backend, s3_client):
        s3_client.head_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject"
        )
        assert backend.exists(PATH) is False

    def test_other_exception_propagates(self, backend, s3_client):
        s3_client.head_object.side_effect = ValueError("unexpected")
        with pytest.raises(ValueError):
            backend.exists(PATH)


# =========================================================
# delete / get_size / stat
# =========================================================
class TestS3ObjectInfo:

    def test_delete(self, backend, s3_client):
        backend.delete(PATH)
        s3_client.delete_object.assert_called_once_with(Bucket="my-bucket", Key="dir/file.csv")

    def test_get_size(self, backend, s3_client):
        s3_client.head_object.return_value = {"ContentLength": 42}
        assert backend.get_size(PATH) == 42
        s3_client.head_object.assert_called_once_with(Bucket="my-bucket", Key="dir/file.csv")

    def test_stat_all_fields(self, backend, s3_client):
        modified = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        s3_client.head_object.return_value = {
            "ContentLength": 10,
            "LastModified": modified,
            "ContentType": "text/csv",
            "ETag": '"abc"',
            "StorageClass": "GLACIER",
        }
        assert backend.stat(PATH) == {
            "size": 10,
            "last_modified": modified,
            "content_type": "text/csv",
            "etag": '"abc"',
            "storage_class": "GLACIER",
        }

    def test_stat_optional_fields_missing(self, backend, s3_client):
        """StorageClass がない場合は STANDARD、その他の任意項目は None"""
        modified = datetime(2026, 1, 1, tzinfo=timezone.utc)
        s3_client.head_object.return_value = {"ContentLength": 1, "LastModified": modified}
        result = backend.stat(PATH)
        assert result["content_type"] is None
        assert result["etag"] is None
        assert result["storage_class"] == "STANDARD"


# =========================================================
# list_files
# MCDC:
#   条件B: ページに Contents があるか
#   条件C: キーが "/" で終わるか (ディレクトリマーカー)
# =========================================================
class TestS3ListFiles:

    def test_pages_combined_and_markers_skipped(self, backend, s3_client):
        """B=True/False × C=True/False"""
        paginator = s3_client.get_paginator.return_value
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "dir/a.csv"}, {"Key": "dir/sub/"}]},
            {},
            {"Contents": [{"Key": "dir/sub/b.csv"}]},
        ]
        assert backend.list_files("s3://my-bucket/dir/") == [
            "s3://my-bucket/dir/a.csv",
            "s3://my-bucket/dir/sub/b.csv",
        ]
        s3_client.get_paginator.assert_called_once_with("list_objects_v2")
        paginator.paginate.assert_called_once_with(Bucket="my-bucket", Prefix="dir/")

    def test_empty(self, backend, s3_client):
        s3_client.get_paginator.return_value.paginate.return_value = [{}]
        assert backend.list_files("s3://my-bucket/none/") == []


# =========================================================
# mkdir
# MCDC:
#   条件D: exist_ok
#   条件E: プレフィックスが既に存在するか
# =========================================================
class TestS3Mkdir:

    @pytest.mark.parametrize("path", ["s3://my-bucket/new_dir", "s3://my-bucket/new_dir/"])
    def test_d_true_puts_marker_without_check(self, backend, s3_client, path):
        """D=True: 存在確認せずにディレクトリマーカーを置く。末尾 "/" は1つにそろえる"""
        backend.mkdir(path, exist_ok=True)
        s3_client.list_objects_v2.assert_not_called()
        s3_client.put_object.assert_called_once_with(Bucket="my-bucket", Key="new_dir/")

    def test_d_false_e_false_creates(self, backend, s3_client):
        s3_client.list_objects_v2.return_value = {"KeyCount": 0}
        backend.mkdir("s3://my-bucket/new_dir", exist_ok=False)
        s3_client.list_objects_v2.assert_called_once_with(Bucket="my-bucket", Prefix="new_dir/", MaxKeys=1)
        s3_client.put_object.assert_called_once_with(Bucket="my-bucket", Key="new_dir/")

    def test_d_false_e_true_raises(self, backend, s3_client):
        s3_client.list_objects_v2.return_value = {"Contents": [{"Key": "new_dir/x"}]}
        with pytest.raises(FileExistsError, match="S3 prefix already exists"):
            backend.mkdir("s3://my-bucket/new_dir", exist_ok=False)
        s3_client.put_object.assert_not_called()


# =========================================================
# is_dir
# MCDC:
#   条件F: キーが空か
#   条件G: キーが "/" で終わるか
#   条件H: キー + "/" のプレフィックスにオブジェクトがあるか
# =========================================================
class TestS3IsDir:

    def test_f_true_bucket_root(self, backend, s3_client):
        assert backend.is_dir("s3://my-bucket") is True
        s3_client.list_objects_v2.assert_not_called()

    def test_g_true_trailing_slash(self, backend, s3_client):
        assert backend.is_dir("s3://my-bucket/dir/") is True
        s3_client.list_objects_v2.assert_not_called()

    def test_h_true_prefix_has_objects(self, backend, s3_client):
        s3_client.list_objects_v2.return_value = {"Contents": [{"Key": "dir/a"}]}
        assert backend.is_dir("s3://my-bucket/dir") is True
        s3_client.list_objects_v2.assert_called_once_with(Bucket="my-bucket", Prefix="dir/", MaxKeys=1)

    def test_h_false_no_objects(self, backend, s3_client):
        s3_client.list_objects_v2.return_value = {"KeyCount": 0}
        assert backend.is_dir("s3://my-bucket/file.csv") is False


# =========================================================
# rename / download_file / upload_file
# =========================================================
class TestS3Transfer:

    def test_rename_copies_then_deletes(self, backend, s3_client):
        backend.rename("s3://src-bucket/old.csv", "s3://dst-bucket/new.csv")
        s3_client.copy_object.assert_called_once_with(
            Bucket="dst-bucket",
            CopySource={"Bucket": "src-bucket", "Key": "old.csv"},
            Key="new.csv",
        )
        s3_client.delete_object.assert_called_once_with(Bucket="src-bucket", Key="old.csv")

    def test_rename_copy_failure_does_not_delete(self, backend, s3_client):
        s3_client.copy_object.side_effect = RuntimeError("copy failed")
        with pytest.raises(RuntimeError):
            backend.rename("s3://b/old.csv", "s3://b/new.csv")
        s3_client.delete_object.assert_not_called()

    def test_download_file(self, backend, s3_client):
        backend.download_file(PATH, "/tmp/local.csv")
        s3_client.download_file.assert_called_once_with("my-bucket", "dir/file.csv", "/tmp/local.csv")

    def test_upload_file(self, backend, s3_client):
        backend.upload_file("/tmp/local.csv", PATH)
        s3_client.upload_file.assert_called_once_with("/tmp/local.csv", "my-bucket", "dir/file.csv")
