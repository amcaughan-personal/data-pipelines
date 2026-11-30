"""Pipeline files: `pipelines/<name>.yaml`, one per pipeline.

Each feed in a pipeline file holds:
- `endpoint` and `spec`: what to ask the API for. The window is added to `spec`.
- `columns`: the column names and types the API must return.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

# The API's column types (its response's `types`).
COLUMN_TYPES = {"integer", "number", "string", "boolean", "timestamp"}


@dataclass(frozen=True)
class Feed:
    pipeline: str
    name: str
    endpoint: str
    columns: dict[str, str]
    spec: dict[str, Any]


def load_feed(pipelines_dir: Path, pipeline: str, feed: str) -> Feed:
    path = pipelines_dir / f"{pipeline}.yaml"
    feeds = yaml.safe_load(path.read_text())["feeds"]
    if feed not in feeds:
        raise ValueError(f"{path} has no feed {feed!r} (it has {sorted(feeds)})")
    definition = feeds[feed]

    unknown = {c: t for c, t in definition["columns"].items() if t not in COLUMN_TYPES}
    if unknown:
        raise ValueError(f"{path}: feed {feed!r} has columns of unknown types: {unknown}")

    return Feed(pipeline, feed, definition["endpoint"], definition["columns"], definition["spec"])
