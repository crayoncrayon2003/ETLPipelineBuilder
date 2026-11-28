import pytest

from etlbuilder.core.infrastructure.storage_backends import (
    BaseStorageBackend,
    LocalStorageBackend,
    MemoryStorageBackend,
    S3StorageBackend,
)

ABSTRACT_METHODS = {
    "read_bytes", "write_bytes", "read_text", "write_text",
    "exists", "delete", "get_size", "list_files",
    "mkdir", "is_dir", "rename", "stat",
}


class TestBaseStorageBackend:

    def test_cannot_instantiate(self):
        with pytest.raises(TypeError):
            BaseStorageBackend()

    def test_abstract_method_set(self):
        assert BaseStorageBackend.__abstractmethods__ == ABSTRACT_METHODS

    def test_subclass_missing_method_cannot_instantiate(self):
        class Incomplete(BaseStorageBackend):
            def read_bytes(self, path):
                return b""

        with pytest.raises(TypeError):
            Incomplete()

    @pytest.mark.parametrize("cls", [LocalStorageBackend, S3StorageBackend, MemoryStorageBackend])
    def test_concrete_backends_implement_all_methods(self, cls):
        backend = cls()
        assert isinstance(backend, BaseStorageBackend)
        assert not getattr(cls, "__abstractmethods__", set())
