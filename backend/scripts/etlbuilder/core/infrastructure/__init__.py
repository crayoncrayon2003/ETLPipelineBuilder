"""
Infrastructure Package

This package provides adapters and resolvers for interacting with external
systems and infrastructure, such as storage backends (local, S3) and
secret management services.

It abstracts away the technical details of these interactions from the
core business logic of the ETL plugins.

The singleton instances are not re-exported from this package. They share their
names with the modules that define them (storage_adapter, secret_resolver), and
re-exporting them would make core.infrastructure.storage_adapter and
core.infrastructure.secret_resolver refer to the instance instead of the module.
Import them from their modules:

    from etlbuilder.core.infrastructure.storage_adapter import storage_adapter
    from etlbuilder.core.infrastructure.secret_resolver import secret_resolver
"""

from .env_detector import is_running_on_aws
from .secret import read_secret_in_dict, read_secret, write_secret
from .storage_path_utils import normalize_path, is_remote_path, is_local_path
from .spark_session_factory import SparkSessionFactory

__all__ = [
    "is_running_on_aws",
    "read_secret_in_dict",
    "read_secret",
    "write_secret",
    "normalize_path",
    "is_remote_path",
    "is_local_path",
    "SparkSessionFactory",
]