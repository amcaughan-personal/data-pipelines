"""Pipeline files: `pipelines/<name>.yaml`, one per pipeline.

Each feed in a pipeline file holds:
- `kind`: `window` (an endless stream, pulled one interval at a time: the window is added to
  `spec`) or `snapshot` (the whole dataset, pulled whole each run).
- `schedule`: how often it runs (its DAG's schedule).
- `endpoint` and `spec`: what to ask the API for.
- `columns`: the column names and types the API must return.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

# The API's column types (its response's `types`).
COLUMN_TYPES = {"integer", "number", "string", "boolean", "timestamp"}
KINDS = {"window", "snapshot"}


@dataclass(frozen=True)
class Feed:
    pipeline: str
    name: str
    kind: str
    endpoint: str
    columns: dict[str, str]
    spec: dict[str, Any]


def load_feed(pipelines_dir: Path, pipeline: str, feed: str) -> Feed:
    path = pipelines_dir / f"{pipeline}.yaml"
    feeds = yaml.safe_load(path.read_text())["feeds"]
    if feed not in feeds:
        raise ValueError(f"{path} has no feed {feed!r} (it has {sorted(feeds)})")
    definition = feeds[feed]

    if definition["kind"] not in KINDS:
        raise ValueError(f"{path}: feed {feed!r} has kind {definition['kind']!r}, not one of {sorted(KINDS)}")
    unknown = {c: t for c, t in definition["columns"].items() if t not in COLUMN_TYPES}
    if unknown:
        raise ValueError(f"{path}: feed {feed!r} has columns of unknown types: {unknown}")

    return Feed(
        pipeline, feed, definition["kind"], definition["endpoint"], definition["columns"], definition["spec"]
    )
