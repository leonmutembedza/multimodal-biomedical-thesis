"""Public API for synchronous project steps. The manifest defines execution order."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


def step(fn=None):
    """Optional marker for a manifest entrypoint."""
    return step if fn is None else fn


def task(**options):
    return step


def pipeline(**options):
    return step


@dataclass(frozen=True)
class Artifact:
    uri: str
    sha256: str = ""
    metrics: dict = field(default_factory=dict)
    step_id: str = ""
    layer: str = ""


@dataclass
class Context:
    project_id: str
    run_id: str
    step_id: str
    layer: str
    _directory: Path
    spark: Any = None
    config: dict = field(default_factory=dict)
    sample: bool = False
    _checks: dict[str, bool] = field(default_factory=dict, init=False)
    _output: Artifact | None = field(default=None, init=False)

    def check(self, name: str, passed: bool) -> None:
        if (
            not isinstance(name, str)
            or not name.strip()
            or not isinstance(passed, bool)
        ):
            raise ValueError("Expected a check name and a boolean")
        self._checks[name] = self._checks.get(name, True) and passed

    def _target(self, name: str) -> Path:
        if not name or Path(name).name != name or name == ".." or "\\" in name:
            raise ValueError("Expected a single output name")
        if self._output is not None:
            raise ValueError("A step must write exactly one artifact")
        return self._directory / name

    def write_bytes(self, name: str, data: bytes) -> Artifact:
        path = self._target(name)
        with path.open("xb") as stream:
            stream.write(data)
        self._output = Artifact(str(path), step_id=self.step_id, layer=self.layer)
        return self._output

    def write_parquet(self, name: str, df) -> Artifact:
        """Write a Spark DataFrame, Arrow table or pandas DataFrame."""
        path = self._target(name)
        if hasattr(df, "write"):
            df.write.parquet(str(path))
        else:
            import pyarrow as pa
            import pyarrow.parquet as pq

            table = (
                df
                if isinstance(df, pa.Table)
                else pa.Table.from_pandas(df, preserve_index=False)
            )
            pq.write_table(table, path)
        self._output = Artifact(
            str(path),
            metrics={"format": "parquet"},
            step_id=self.step_id,
            layer=self.layer,
        )
        return self._output
