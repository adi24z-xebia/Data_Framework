from pathlib import Path

import pytest

from mdif.config.models import ProjectConfig
from mdif.config.naming import Naming

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def project() -> ProjectConfig:
    return ProjectConfig(project_code="demo", catalog="workspace", schema_prefix="demo")


@pytest.fixture
def naming(project) -> Naming:
    return Naming(project)


@pytest.fixture
def demo_yaml() -> str:
    return (ROOT / "demo" / "project.yaml").read_text()
