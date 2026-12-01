from abc import ABC, abstractmethod
from collections.abc import Iterator
from dataclasses import dataclass

import httpx

from thesis_ingest.config import Settings
from thesis_ingest.core.hashing import sha256
from thesis_ingest.core.models import DatasetInfo, RecordPlan
from thesis_ingest.storage import LocalStorage


@dataclass
class IngestContext:
    settings: Settings
    client: httpx.Client
    storage: LocalStorage

    def metadata_reference(self, dataset: str, relative: str, role: str) -> dict[str, str]:
        """Capture a content reference when a source imports shared metadata."""
        uri = self.storage.uri(dataset, relative)
        return {"uri": uri, "sha256": sha256(self.storage.resolve(uri)), "role": role}


class Source(ABC):
    info: DatasetInfo

    def prepare(self, ctx: IngestContext) -> None:
        return None

    @abstractmethod
    def plan(self, ctx: IngestContext) -> Iterator[RecordPlan]:
        yield RecordPlan("_metadata", None, [])

    def enrich(self, plan: RecordPlan, paths: dict[str, object]) -> None:
        return None
