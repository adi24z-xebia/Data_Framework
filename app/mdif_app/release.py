"""The framework release the app carries and pushes into a workspace: wheel, notebooks, demo YAML.

In the Docker image everything sits under MDIF_RELEASE_DIR (/app/release). In a source checkout the
repo root is used, with the wheel from `python -m build` in dist/.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import mdif

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Release:
    root: Path
    wheel: Path | None
    notebooks: list[Path]
    demo_yaml: Path | None

    @property
    def version(self) -> str:
        return mdif.__version__

    @property
    def problems(self) -> list[str]:
        out = []
        if self.wheel is None:
            out.append(f"no mdif-{self.version} wheel in {self.root / 'dist'} (run `python -m build --wheel`)")
        if not self.notebooks:
            out.append(f"no notebooks in {self.root / 'notebooks'}")
        return out


def find_release(root: str | Path | None = None) -> Release:
    base = Path(root or os.environ.get("MDIF_RELEASE_DIR") or REPO_ROOT)
    wheels = sorted((base / "dist").glob(f"mdif-{mdif.__version__}-*.whl"))
    notebooks = sorted(p for p in (base / "notebooks").glob("*.py") if p.name[:2].isdigit())
    demo = base / "demo" / "project.yaml"
    return Release(base, wheels[-1] if wheels else None, notebooks, demo if demo.exists() else None)
