import types

from etlbuilder import core
import etlbuilder.core.infrastructure as infrastructure
from etlbuilder.core.infrastructure.secret_resolver import BaseSecretResolver
from etlbuilder.core.infrastructure.storage_adapter import StorageAdapter


class TestInfrastructurePackageNames:
    """
    core.infrastructure の属性名 storage_adapter / secret_resolver は常にモジュールを指す。
    シングルトンのインスタンスはそれぞれのモジュールから import する。
    """

    def test_storage_adapter_attribute_is_module(self):
        assert isinstance(infrastructure.storage_adapter, types.ModuleType)
        assert isinstance(infrastructure.storage_adapter.storage_adapter, StorageAdapter)

    def test_secret_resolver_attribute_is_module(self):
        assert isinstance(infrastructure.secret_resolver, types.ModuleType)
        assert isinstance(infrastructure.secret_resolver.secret_resolver, BaseSecretResolver)

    def test_instances_not_in_all(self):
        assert "storage_adapter" not in infrastructure.__all__
        assert "secret_resolver" not in infrastructure.__all__

    def test_core_package_exports_same_singletons(self):
        """core パッケージからの公開は従来どおりインスタンスで、モジュールのものと同一"""
        assert core.storage_adapter is infrastructure.storage_adapter.storage_adapter
        assert core.secret_resolver is infrastructure.secret_resolver.secret_resolver
