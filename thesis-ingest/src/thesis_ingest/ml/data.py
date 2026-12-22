"""Catalog-backed Gold CSV streams for training and training-only exploration."""

import csv
import hashlib
import math
import re
from collections import Counter
from itertools import batched, zip_longest
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np

from thesis_ingest.catalog.db import connect, is_sqlite_dsn
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.config import get_settings
from thesis_ingest.core.hashing import sha256
from thesis_ingest.gold.validation import TARGET_CONTEXT, WINDOW_COLUMNS
from thesis_ingest.processing.splits import audit_gold_splits, subject_split
from thesis_ingest.storage import make_layer_storage

_KEYS = ["source_record_id", "split"]
_CATALOG = """SELECT DISTINCT g.dataset_id,g.feature_version,d.name
              FROM catalog.gold_artifact g JOIN catalog.dataset d USING(dataset_id)
              WHERE g.source_record_id <> '_metadata'"""


def _projects(conn):
    if (
        is_sqlite_dsn(get_settings().catalog_dsn)
        or not conn.execute("SELECT to_regclass('catalog.project_attempt')").fetchone()[
            0
        ]
    ):
        return
    for project, step, output in conn.execute(
        """SELECT project_id,step_id,output FROM catalog.project_attempt
           WHERE status='succeeded' AND output->>'layer'='gold'
           AND output->>'uri' LIKE '%.csv' ORDER BY recorded_at DESC"""
    ):
        if output.get("quarantined") is not False or output.get("sample") is not False:
            continue
        source = Path(output["uri"])
        key = hashlib.sha256(output["run_id"].encode()).hexdigest()
        for root in make_layer_storage(get_settings(), "gold").roots:
            relative = Path("projects") / project / key / step / "data"
            base = root.resolve() / relative
            # Compose records the scheduler mount; resolve it against the same
            # layer on the dashboard host, retaining all path and checksum checks.
            path = source
            if path.parent == Path("/data/gold") / relative:
                path = base / path.name
            if (
                path.parent == base
                and path.resolve() == path
                and path.is_file()
                and all(re.fullmatch(r"[\w-]+", x) for x in (project, step))
            ):
                descriptor = dict(
                    id=f"project:{project}:{step}",
                    version=key,
                    name=f"{project} / {step}",
                )
                yield descriptor, path, output["sha256"]
                break


def datasets() -> list[dict]:
    with connect() as conn:
        result = [
            dict(id=d, version=v, name=n)
            for d, v, n in conn.execute(_CATALOG + " ORDER BY 1,2")
        ]
        for descriptor, path, _ in _projects(conn):
            with path.open(encoding="utf-8-sig", newline="") as file:
                if _project_columns(next(csv.reader(file), [])):
                    result.append(descriptor)
        return result


def _project_columns(header):
    # Workbook authors must opt predictors in explicitly. Ignore undeclared metadata.
    features = [c for c in header if c.startswith("feature_") and not c.endswith("_id")]
    targets = [c for c in header if c in ("target", "label") or c.startswith("target_")]
    subject = next(
        (c for c in ("source_subject_id", "subject_id", "patient_id") if c in header),
        None,
    )
    if features and subject and _KEYS[0] in header and len(set(header)) == len(header):
        return features, targets, subject


def _number(value):
    if not value.strip():
        return None
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Nonfinite Gold feature")
    return number


def _workbook(path, digest):
    if sha256(path) != digest:
        raise ValueError("Workbook checksum mismatch")
    with path.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.reader(file, strict=True)
        header = next(reader, [])
        columns = _project_columns(header)
        if not columns:
            raise ValueError("Missing workbook identifiers or feature columns")
        features, targets, subject = columns
        yield features, targets
        owners = {}
        for values in reader:
            row = dict(zip(header, values, strict=True))
            record, person = row[_KEYS[0]].strip(), row[subject].strip()
            split = subject_split(person)
            if (
                not record
                or not person
                or owners.setdefault(record, person) != person
                or row.get("split", split) != split
            ):
                raise ValueError("Invalid workbook record or subject split")
            yield (
                dict(source_record_id=record, split=split)
                | {c: _number(row[c]) for c in features}
                | {c: row[c] or None for c in targets}
            )


def _pairs(schema, primary):
    if schema["kind"] == "ppg_multisignal":
        for key, signal in schema["signals"].items():
            yield (
                schema["signal_feature_artifacts"][key],
                schema["target_artifacts"][key],
                signal["feature_names"],
                signal["target_columns"],
            )
    else:
        yield (
            primary,
            schema["target_artifact"],
            schema.get("features") or schema["feature_columns"],
            schema["target_columns"],
        )


def _file(storage, dataset, version, entry, role):
    relative = entry["path"]
    if (
        entry["role"] != role
        or not relative.startswith(f"versions/{version}/")
        or not relative.endswith(".csv")
        or any(c in relative for c in "?#")
    ):
        raise ValueError("Invalid Gold artifact path or role")
    path = storage.resolve(storage.uri(dataset, relative))
    if not any(
        path.resolve() == root.resolve() / dataset / relative for root in storage.roots
    ):
        raise ValueError("Gold path escapes dataset")
    if sha256(path) != entry["sha256"]:
        raise ValueError("Gold checksum mismatch")
    return path.open(encoding="utf-8", newline="")


def _rows(storage, dataset, version, record, split, inventory, pair):
    x, y, features, targets = pair
    a, b = inventory[x], inventory[y]
    with (
        _file(storage, dataset, version, a, "features") as xf,
        _file(storage, dataset, version, b, "targets") as yf,
    ):
        xs, ys = csv.reader(xf, strict=True), csv.reader(yf, strict=True)
        hx, hy = next(xs, []), next(ys, [])
        keys = ["source_record_id"]
        if "window_index" in hx:
            keys.append("window_index")
        context = WINDOW_COLUMNS if len(keys) == 2 else ["width_px", "height_px"]
        join = keys + (WINDOW_COLUMNS if "start_s" in hy else [])
        if (
            hx != a["columns"]
            or hy != b["columns"]
            or hx != keys + context + features
            or hy != join + targets
            or len(set(hx)) != len(hx)
            or len(set(hy)) != len(hy)
        ):
            raise ValueError("Gold header mismatch")
        count, previous = 0, -1
        for count, (left, right) in enumerate(zip_longest(xs, ys), 1):
            if (
                not left
                or not right
                or len(left) != len(hx)
                or len(right) != len(hy)
                or left[0] != record
                or left[: len(join)] != right[: len(join)]
            ):
                raise ValueError("Misaligned Gold features and targets")
            index = int(left[1]) if len(keys) == 2 else 0
            if index <= previous:
                raise ValueError("Duplicate or unordered Gold row")
            previous = index
            yield (
                dict(source_record_id=record, split=split)
                | dict(zip(features, map(_number, left[len(keys) + len(context) :])))
                | dict(zip(targets, (v or None for v in right[len(join) :])))
            )
        if not count or count != a["rows"] or count != b["rows"]:
            raise ValueError("Gold row count mismatch")


def _base_stream(dataset, version):
    with connect() as conn:
        if dataset.startswith("project:"):
            for descriptor, path, digest in _projects(conn):
                if (descriptor["id"], descriptor["version"]) == (dataset, version):
                    yield from _workbook(path, digest)
                    return
            raise ValueError("Unknown Gold project version")
        if (
            not all(re.fullmatch(r"[\w-][\w.-]*", s) for s in (dataset, version))
            or not conn.execute(
                _CATALOG + " AND g.dataset_id=%s AND g.feature_version=%s",
                (dataset, version),
            ).fetchone()
        ):
            raise ValueError("Unknown Gold dataset version")
        inputs = CatalogRepository(conn).gold_split_inputs(dataset, version)
        audit_gold_splits(inputs)
        splits = {r: s for r, _, _, s, pk in inputs if pk is not None}
        storage = make_layer_storage(get_settings(), "gold")
        sql = """SELECT source_record_id,split,gold_uri,feature_schema FROM catalog.gold_artifact
                 WHERE dataset_id=%s AND feature_version=%s AND source_record_id <> '_metadata'
                 ORDER BY source_record_id"""
        # Discover the union across signals before emitting a single CSV header.
        features, targets = {}, {}
        for record, split, uri, schema in conn.execute(sql, (dataset, version)):
            if (
                not split
                or splits.get(record) != split
                or not uri.startswith(f"gold://{dataset}/")
            ):
                raise ValueError("Missing Silver record or invalid Gold split/URI")
            for _, _, xs, ys in _pairs(schema, uri.split("/", 3)[3]):
                features.update(dict.fromkeys(xs))
                targets.update(dict.fromkeys(ys))
        if (
            not features
            or features.keys() & targets.keys()
            or (features.keys() | targets.keys())
            & (
                TARGET_CONTEXT
                | {"split", "subject_id", "patient_id", "source_subject_id"}
            )
        ):
            raise ValueError("Invalid or overlapping Gold columns")
        yield list(features), list(targets)
        for record, split, uri, schema in conn.execute(sql, (dataset, version)):
            entries = schema["artifacts"]
            inventory = {item["path"]: item for item in entries}
            primary = uri.removeprefix(f"gold://{dataset}/")
            pairs = list(_pairs(schema, primary))
            if (
                len(entries) != len(inventory)
                or primary not in {p[0] for p in pairs}
                or not split
                or splits.get(record) != split
            ):
                raise ValueError("Invalid Gold inventory or split")
            for pair in pairs:
                yield from _rows(
                    storage, dataset, version, record, split, inventory, pair
                )


def _stream(dataset, version):
    stream = iter(_base_stream(dataset, version))
    features, targets = next(stream)
    from thesis_ingest.ml.labeling import values_by_record

    labels = values_by_record(dataset, version)
    names = sorted({target for values in labels.values() for target in values})
    if set(names) & set(features):
        raise ValueError("A saved label conflicts with a Gold feature")
    yield features, targets + [name for name in names if name not in targets]
    for row in stream:
        record_labels = labels.get(row["source_record_id"], {})
        yield row | {name: value for name, value in record_labels.items() if name in names}


def export(dataset: str, version: str, path: Path) -> dict:
    """Publish only complete, validated exports to a new caller-owned file."""
    stream = _stream(dataset, version)
    features, targets = next(stream)
    splits = Counter()
    with NamedTemporaryFile(
        dir=path.parent, mode="w", encoding="utf-8", newline=""
    ) as file:
        writer = csv.DictWriter(file, _KEYS + features + targets)
        writer.writeheader()
        for row in stream:
            writer.writerow(row)
            splits[row["split"]] += 1
        if not splits:
            raise ValueError("Empty Gold dataset")
        file.flush()
        path.hardlink_to(file.name)
    return dict(
        features=features, targets=targets, rows=splits.total(), splits=dict(splits)
    )


def explore(dataset: str, version: str) -> dict:
    stream = _stream(dataset, version)
    features, targets = next(stream)
    splits, preview = Counter(), []
    target_counts = {name: Counter() for name in targets}
    target_classes = {name: set() for name in targets}

    def training():
        for row in stream:
            splits[row["split"]] += 1
            for name in targets:
                if row.get(name) is not None:
                    target_counts[name][row["split"]] += 1
                    if row["split"] == "train":
                        target_classes[name].add(str(row[name]))
            if row["split"] == "train":
                if len(preview) < 100:
                    preview.append(row)
                yield [row.get(c) for c in features]

    # Pairwise complete observations for sparse, multi-signal feature tables.
    n = len(features)
    count, sums, squares, products = np.zeros((4, n, n))
    low, high = np.full(n, np.inf), np.full(n, -np.inf)
    for batch in batched(training(), 1024):
        values = np.asarray(batch, dtype=float)
        valid = np.isfinite(values).astype(float)
        low = np.minimum(low, np.min(np.where(valid, values, np.inf), axis=0))
        high = np.maximum(high, np.max(np.where(valid, values, -np.inf), axis=0))
        x = np.nan_to_num(values)
        count += valid.T @ valid
        sums += x.T @ valid
        squares += (x * x).T @ valid
        products += x.T @ x
    if not splits:
        raise ValueError("Empty Gold dataset")
    stats = {
        c: dict(
            min=float(low[i]),
            max=float(high[i]),
            mean=float(sums[i, i] / count[i, i]),
            missing=splits["train"] - int(count[i, i]),
        )
        for i, c in enumerate(features)
        if count[i, i]
    }
    with np.errstate(divide="ignore", invalid="ignore"):
        variance = np.maximum(0, squares - sums * sums / count)
        corr = (products - sums * sums.T / count) / np.sqrt(variance * variance.T)
    correlations = {
        c: {
            d: float(np.clip(corr[i, j], -1, 1))
            for j, d in enumerate(features)
            if count[i, j] > 1 and np.isfinite(corr[i, j])
        }
        for i, c in enumerate(features)
    }
    return dict(
        features=features,
        targets=targets,
        rows=preview,
        splits=dict(splits),
        target_counts={name: {split: counts.get(split, 0) for split in ("train", "validation", "test")}
                       for name, counts in target_counts.items()},
        target_classes={name: sorted(values) for name, values in target_classes.items()},
        stats=stats,
        correlations=correlations,
    )


def target_counts(dataset: str, version: str) -> dict:
    stream = _stream(dataset, version)
    _, targets = next(stream)
    counts = {name: Counter() for name in targets}
    classes = {name: set() for name in targets}
    for row in stream:
        for name in targets:
            if row.get(name) is not None:
                counts[name][row["split"]] += 1
                if row["split"] == "train":
                    classes[name].add(str(row[name]))
    return {name: {**{split: values.get(split, 0) for split in ("train", "validation", "test")},
                   "classes_train": sorted(classes[name])}
            for name, values in counts.items()}
