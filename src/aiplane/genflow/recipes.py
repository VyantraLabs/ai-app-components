"""What each job type runs, read from `recipe_config` in the platform configuration.

Why: a new kind of output is a configuration entry on one of four recipes, not a new workflow.
The job API copies the spec into the workflow input, so workflows never read configuration and
replay stays deterministic.
"""
from __future__ import annotations

from collections.abc import Collection
from typing import Literal

from pydantic import BaseModel, ConfigDict

from ..core.config import PlatformConfig
from .policies import INGEST_QUEUE, QUEUES

INGEST_JOB = "pack_ingest"
WORKFLOW_BY_RECIPE = {
    "extract_or_generate": "ExtractOrGenerateWorkflow",
    "map_reduce": "MapReduceWorkflow",
    "per_item": "PerItemWorkflow",
    "translate": "TranslateWorkflow",
}


class RecipeSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    queue: Literal["interactive", "bulk", "ingest"] = "bulk"
    task: str = ""  # the request to the model; {title} and {description} are the item's
    extractor: str | None = None  # extract_or_generate: a structure to take from the document first
    summarise: bool = False  # summarise sections before the model call
    items: str = "request"  # map_reduce, per_item: the ItemSource
    evidence: Literal["retrieval", "transcript"] = "retrieval"  # per_item
    items_key: str = "items"  # the artifact content key holding the list
    text_fields: list[str] = ["title", "body"]  # where inline [E1] citations are looked for
    reduce: Literal["dedupe", "concat"] = "dedupe"  # map_reduce: dedupe is by title
    wait_s: int = 0  # per_item: how long to retry while evidence is not ready


def recipes(config: PlatformConfig) -> dict[str, RecipeSpec]:
    found: dict[str, RecipeSpec] = {}
    for name, raw in config.recipe_config.items():
        atype = config.artifact_types.get(name)
        if atype is None or name == INGEST_JOB or ":" in name:
            raise ValueError(f"recipe_config {name!r} is not the name of a configured artifact type")
        spec = RecipeSpec.model_validate(raw)
        properties = atype.output_schema.get("properties")
        listed = atype.recipe in ("extract_or_generate", "map_reduce")
        if listed and properties is not None and spec.items_key not in properties:
            raise ValueError(f"recipe {name!r}: items_key {spec.items_key!r} is not in its output_schema")
        if atype.recipe in ("map_reduce", "per_item") and not spec.task.strip():
            raise ValueError(f"recipe {name!r} needs a task")
        found[name] = spec
    return found


def job_routes(config: PlatformConfig) -> dict[str, tuple[str, str]]:
    """job type -> (workflow class name, task queue)."""
    routes = {INGEST_JOB: ("PackIngestWorkflow", INGEST_QUEUE)}
    for name, spec in recipes(config).items():
        routes[name] = (WORKFLOW_BY_RECIPE[config.artifact_types[name].recipe], QUEUES[spec.queue])
    return routes


def check_plugins(config: PlatformConfig, extractors: Collection[str], item_sources: Collection[str]) -> None:
    """Every name a recipe refers to must be provided by the code loaded into this process."""
    for name, spec in recipes(config).items():
        if spec.extractor and spec.extractor not in extractors:
            raise ValueError(f"recipe {name!r} names an unknown extractor {spec.extractor!r}")
        iterates = config.artifact_types[name].recipe in ("map_reduce", "per_item")
        if iterates and spec.items not in item_sources:
            raise ValueError(f"recipe {name!r} names an unknown item source {spec.items!r}")
