"""Synthetic fixture for functional checks only."""

import csv
from pathlib import Path

from thesis_ingest.projects.sdk import pipeline, task


@task(layer="bronze", quality=["non_empty"])
def ingest(ctx):
    return ctx.write_bytes("samples.csv", b"time,value\n0,3\n1,4\n")


@task(layer="silver", quality=[{"min_rows": 2}, {"not_null": ["value"]}])
def scale(ctx, source):
    import pyarrow as pa

    with Path(source.uri).open() as stream:
        values = [
            int(row["value"]) * ctx.config["scale"] for row in csv.DictReader(stream)
        ]
    return ctx.write_parquet("scaled.parquet", pa.table({"value": values}))


@task(layer="gold")
def summarize(ctx, cleaned):
    import pyarrow.parquet as pq

    values = pq.read_table(cleaned.uri)["value"].to_pylist()
    ctx.check("has_samples", bool(values))
    return ctx.write_bytes(
        "summary.csv", f"mean\n{sum(values) / len(values)}\n".encode()
    )


@pipeline()
def example():
    source = ingest()
    cleaned = scale(source)
    summarize(cleaned)
