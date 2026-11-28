import ast
import importlib.util
import os

BACKEND_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load_scripts_package():
    """backend/scripts/etlbuilder/__init__.py をファイルパスから読み込む"""
    path = os.path.join(BACKEND_DIR, "scripts", "etlbuilder", "__init__.py")
    spec = importlib.util.spec_from_file_location("_scripts_package_info", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _setup_py_version():
    """setup.py の setup(version=...) の値を、setup.py を実行せずに取り出す"""
    with open(os.path.join(BACKEND_DIR, "setup.py"), encoding="utf-8") as f:
        tree = ast.parse(f.read())
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "setup":
            for kw in node.keywords:
                if kw.arg == "version":
                    return ast.literal_eval(kw.value)
    raise AssertionError("setup(version=...) not found in setup.py")


class TestVersion:
    """バージョン番号は scripts/etlbuilder/__init__.py と setup.py の2か所に書かれているため、一致を確かめる"""

    def test_package_info(self):
        info = _load_scripts_package()
        assert info.__author__
        assert info.__version__

    def test_version_matches_setup_py(self):
        assert _load_scripts_package().__version__ == _setup_py_version()
