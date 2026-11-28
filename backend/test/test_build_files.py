import importlib.metadata
import importlib.util
import os
import re
import shutil
import subprocess

import pytest

BACKEND_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO_DIR = os.path.dirname(BACKEND_DIR)

SHELL_SCRIPTS = [
    os.path.join(BACKEND_DIR, "build-linux-wheel.sh"),
    os.path.join(BACKEND_DIR, "build-linux-binary-auto.sh"),
    os.path.join(BACKEND_DIR, "build-linux-binary-manual.sh"),
    os.path.join(REPO_DIR, "frontend", "build-linux-AppImage.sh"),
]


def _read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


# =========================================================
# シェルスクリプト
# bash は CRLF の行末を受け付けないため、LF であることと構文を確かめる。
# =========================================================
class TestShellScripts:

    @pytest.mark.parametrize("path", SHELL_SCRIPTS, ids=os.path.basename)
    def test_lf_line_endings(self, path):
        assert b"\r\n" not in _read_bytes(path)

    @pytest.mark.skipif(shutil.which("bash") is None, reason="bash is not available")
    @pytest.mark.parametrize("path", SHELL_SCRIPTS, ids=os.path.basename)
    def test_bash_syntax(self, path):
        result = subprocess.run(["bash", "-n", path], capture_output=True, text=True)
        assert result.returncode == 0, result.stderr

    def test_gitattributes_keeps_shell_scripts_lf(self):
        with open(os.path.join(REPO_DIR, ".gitattributes"), encoding="utf-8") as f:
            rules = [line.split() for line in f if line.strip() and not line.startswith("#")]
        assert ["*.sh", "text", "eol=lf"] in rules

    @pytest.mark.parametrize("path", [
        os.path.join(BACKEND_DIR, "build-linux-wheel.sh"),
        os.path.join(BACKEND_DIR, "build-linux-binary-manual.sh"),
    ], ids=os.path.basename)
    def test_runs_from_its_own_directory(self, path):
        """どこから起動しても backend/ を基準に動くよう、最初にスクリプトの場所へ移動する"""
        with open(path, encoding="utf-8") as f:
            lines = [line.strip() for line in f if line.strip() and not line.strip().startswith("#")]
        assert lines[0] == "set -e"
        assert lines[1] == 'cd "$(dirname "$0")"'


# =========================================================
# パッケージング
# setup.py は requirements.txt から install_requires を作るため、
# sdist に requirements.txt が含まれている必要がある。
# =========================================================
class TestPackaging:

    def test_setup_py_reads_requirements_txt(self):
        with open(os.path.join(BACKEND_DIR, "setup.py"), encoding="utf-8") as f:
            assert 'parse_requirements("requirements.txt")' in f.read()

    def test_manifest_includes_requirements_txt(self):
        with open(os.path.join(BACKEND_DIR, "MANIFEST.in"), encoding="utf-8") as f:
            directives = [line.split() for line in f if line.strip() and not line.startswith("#")]
        assert ["include", "requirements.txt"] in directives


# =========================================================
# 手作業版のビルドスクリプト (PyInstaller)
# パッケージやモジュールを手で列挙しているため、仮想環境の中身と食い違うことがある。
# --copy-metadata は配布パッケージが見つからないとビルドを止め、それ以外の指定は
# 見つからなくても警告だけで何も取り込まない。どちらも、列挙した名前が今の環境に
# 存在することを確かめる。
# MCDC:
#   条件A: 指定の種類 (--copy-metadata は配布名 / それ以外はモジュール名で確かめる)
# =========================================================
MANUAL_BUILD_SCRIPTS = [
    os.path.join(BACKEND_DIR, "build-linux-binary-manual.sh"),
    os.path.join(BACKEND_DIR, "build-win-exe-manual.ps1"),
]
_OPTION_PATTERN = re.compile(
    r"--(collect-all|copy-metadata|collect-submodules|hidden-import|exclude-module)\s+([A-Za-z0-9_.\-]+)"
)


def _pyinstaller_options(path):
    with open(path, encoding="utf-8") as f:
        return _OPTION_PATTERN.findall(f.read())


def _module_exists(name):
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ValueError):
        return False


def _distribution_exists(name):
    try:
        importlib.metadata.distribution(name)
        return True
    except importlib.metadata.PackageNotFoundError:
        return False


class TestManualBuildScripts:

    @pytest.mark.parametrize("path", MANUAL_BUILD_SCRIPTS, ids=os.path.basename)
    def test_options_found(self, path):
        assert _pyinstaller_options(path), "no PyInstaller options found"

    @pytest.mark.parametrize("path", MANUAL_BUILD_SCRIPTS, ids=os.path.basename)
    def test_a_copy_metadata_distributions_installed(self, path):
        """A=--copy-metadata: 配布パッケージがインストールされている"""
        missing = [name for option, name in _pyinstaller_options(path)
                   if option == "copy-metadata" and not _distribution_exists(name)]
        assert missing == []

    @pytest.mark.parametrize("path", MANUAL_BUILD_SCRIPTS, ids=os.path.basename)
    def test_a_modules_importable(self, path):
        """A=--collect-all / --collect-submodules / --hidden-import: モジュール名として見つかる"""
        missing = [f"--{option} {name}" for option, name in _pyinstaller_options(path)
                   if option in ("collect-all", "collect-submodules", "hidden-import")
                   and not _module_exists(name)]
        assert missing == []

    @pytest.mark.parametrize("path", MANUAL_BUILD_SCRIPTS, ids=os.path.basename)
    def test_no_duplicate_options(self, path):
        options = _pyinstaller_options(path)
        duplicates = sorted({f"--{o} {n}" for o, n in options if options.count((o, n)) > 1})
        assert duplicates == []

    @pytest.mark.parametrize("path", MANUAL_BUILD_SCRIPTS, ids=os.path.basename)
    def test_collects_project_package(self, path):
        """プロジェクトのパッケージ etlbuilder を丸ごと取り込む (プラグインの自動検出のため)"""
        assert ("collect-submodules", "etlbuilder") in _pyinstaller_options(path)

    def test_linux_and_windows_scripts_list_same_options(self):
        linux, windows = (sorted(_pyinstaller_options(p)) for p in MANUAL_BUILD_SCRIPTS)
        assert linux == windows
