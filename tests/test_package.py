"""Package-foundation checks for Milestone 01."""

import importlib
import tomllib
from pathlib import Path

import marketwatch

ROOT = Path(__file__).resolve().parents[1]

FUTURE_PACKAGES = (
    "marketwatch.aggregation",
    "marketwatch.api",
    "marketwatch.dashboard",
    "marketwatch.database",
    "marketwatch.evaluation",
    "marketwatch.features",
    "marketwatch.ingestion",
    "marketwatch.models",
    "marketwatch.services",
)


def test_installed_version_matches_pyproject() -> None:
    with (ROOT / "pyproject.toml").open("rb") as project_file:
        project = tomllib.load(project_file)["project"]

    assert project["name"] == "marketwatch"
    assert marketwatch.__version__ == project["version"]


def test_future_boundaries_are_importable_packages() -> None:
    for module_name in FUTURE_PACKAGES:
        module = importlib.import_module(module_name)
        assert module.__name__ == module_name
        assert module.__file__ is not None
        assert Path(module.__file__).name == "__init__.py"
