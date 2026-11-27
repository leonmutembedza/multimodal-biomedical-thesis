"""Dataset adapter registry used by the CLI, API, and task runner."""

from __future__ import annotations

from thesis_ingest.silver.adapters.datasets import (
    BIDMCAdapter,
    BUTPPGAdapter,
    CirCorAdapter,
    ICBHIAdapter,
    NIHChestXray14Adapter,
    VitalDBAdapter,
)
from thesis_ingest.silver.models import DatasetDefinition

ADAPTERS = {
    "bidmc": BIDMCAdapter,
    "butppg": BUTPPGAdapter,
    "vitaldb": VitalDBAdapter,
    "circor": CirCorAdapter,
    "icbhi": ICBHIAdapter,
    "nih_cxr14": NIHChestXray14Adapter,
}


def definitions() -> list[DatasetDefinition]:
    return [DatasetDefinition(key, cls.display_name, cls.modality, cls.__name__) for key, cls in ADAPTERS.items()]


def make_adapter(dataset_id: str):
    try:
        return ADAPTERS[dataset_id]()
    except KeyError as exc:
        raise ValueError(f"Silver processing is not configured for dataset {dataset_id!r}") from exc
