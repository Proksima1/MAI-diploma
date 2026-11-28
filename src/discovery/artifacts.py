"""Resolve the shared output directory for generated artifacts."""

import os
from pathlib import Path


def artifacts_dir(project_root: Path | None = None) -> Path:
    """Return the configured output directory or the project's sibling artifacts directory."""
    configured_dir = os.getenv("DISCOVERY_ARTIFACTS_DIR", "")
    if configured_dir != "":
        return Path(configured_dir)

    if project_root is None:
        current_dir = Path.cwd()
        project_root = next(
            (
                directory
                for directory in (current_dir, *current_dir.parents)
                if (directory / "pyproject.toml").is_file()
            ),
            current_dir,
        )
    return project_root.resolve().parent / "artifacts"
