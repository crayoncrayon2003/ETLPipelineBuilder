import os
import shutil
import subprocess
import sys


def clear_pytest_cache(*base_dirs):
    """
    Delete the .pytest_cache directory under each of base_dirs.

    pytest keeps the IDs of failed tests in the cache across runs, including tests that
    have since been renamed or removed. Deleting it before every run keeps the cache
    limited to the current run.
    """
    for base_dir in base_dirs:
        cache_dir = os.path.join(base_dir, ".pytest_cache")
        if os.path.isdir(cache_dir):
            shutil.rmtree(cache_dir)
            print(f"Removed pytest cache: {cache_dir}")


def run_tests(target_dirs, ignore_dirs):
    """
    Run pytest with coverage for selected directories and ignore specified directories.
    Branch coverage (--cov-branch) is enabled.
    Generates HTML report.
    """
    test_dir = os.path.abspath(os.path.dirname(__file__))        # backend/test
    backend_dir = os.path.abspath(os.path.join(test_dir, ".."))  # backend

    # pytest places its cache in the rootdir (backend); backend/test is included in case
    # pytest was ever started with backend/test as the rootdir.
    clear_pytest_cache(backend_dir, test_dir)

    # Construct the pytest command
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        test_dir,
    ]

    # Add coverage target directories as absolute paths.
    # coverage treats a --cov value that is not an existing directory (relative to the
    # current working directory) as a package name, and then only measures modules imported
    # under that package name. Modules under scripts/ are imported under the package name
    # etlbuilder ("etlbuilder.core.xxx", ...), not "scripts", so a package-name match would miss
    # them; a directory match measures every file under the directory regardless of how it was
    # imported.
    for d in target_dirs:
        cmd.append(f"--cov={os.path.join(backend_dir, d)}")

    # Enable branch coverage
    cmd.append("--cov-branch")

    # Coverage settings (paths omitted from measurement) live in .coveragerc next to this file.
    cmd.append(f"--cov-config={os.path.join(test_dir, '.coveragerc')}")

    # Specify HTML coverage report
    cmd.append(f"--cov-report=html:{os.path.join(test_dir, 'coverage_html')}")
    cmd.append("--cov-report=term-missing")

    # Specify directories to ignore
    for d in ignore_dirs:
        cmd.append(f"--ignore={os.path.join(backend_dir, d)}")

    print("Running tests with coverage (branch coverage enabled)...")
    print("Command:", " ".join(cmd))

    # Run pytest in a subprocess
    try:
        subprocess.check_call(cmd)
    except subprocess.CalledProcessError as e:
        print(f"Tests failed with exit code {e.returncode}")
        sys.exit(e.returncode)
    else:
        print("✅ All tests completed successfully!")
        print(f"HTML coverage report generated at: {os.path.join(test_dir, 'coverage_html', 'index.html')}")

if __name__ == "__main__":
    target_dirs = [
        "scripts"
    ]
    ignore_dirs = [
        "scripts/etlbuilder/plugins"
    ]
    run_tests(target_dirs=target_dirs, ignore_dirs=ignore_dirs)
