"""Configuration loader for classifier.yaml."""

from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = REPO_ROOT / "classifier.yaml"


def load_config(path: Path | None = None) -> dict[str, Any]:
    import yaml

    cfg_path = path or DEFAULT_CONFIG_PATH
    with cfg_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)
