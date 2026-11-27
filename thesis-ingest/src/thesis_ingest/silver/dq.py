"""YAML-backed rule evaluation for Silver dataset records."""

from __future__ import annotations

from importlib.resources import files
from typing import Any

import yaml

from thesis_ingest.silver.models import DQResult, EntityResult


class DQEngine:
    def __init__(self, rule_overrides: dict[str, str] | None = None):
        self.rule_overrides = rule_overrides or {}

    def rules(self, dataset_id: str) -> list[dict[str, Any]]:
        path = files("thesis_ingest.silver.rules").joinpath(f"{dataset_id}.yaml")
        if not path.is_file():
            raise ValueError(f"No Silver DQ rule file configured for dataset {dataset_id}")
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        rules = document.get("rules")
        if not isinstance(rules, list):
            raise TypeError(f"Silver DQ rule file for {dataset_id} has no rules list")
        return rules

    def evaluate(self, dataset_id: str, result: EntityResult) -> EntityResult:
        configured = {rule["id"]: rule for rule in self.rules(dataset_id)}
        adjusted = []
        for dq in result.dq_results:
            rule = configured.get(dq.rule_id)
            if rule is None:
                raise ValueError(f"DQ result {dq.rule_id!r} has no configured rule for {dataset_id}")
            severity = self.rule_overrides.get(dq.rule_id, rule.get("severity", dq.severity))
            if severity not in {"warn", "error"}:
                raise ValueError(f"Invalid severity {severity!r} for rule {dq.rule_id}")
            passed = dq.passed
            threshold = rule.get("threshold")
            if threshold is not None and isinstance(dq.measured_value, (float, int)):
                if dq.rule_id in {"sqi_minimum", "image_nonblank"}:
                    passed = float(dq.measured_value) >= float(threshold) if dq.rule_id == "sqi_minimum" else passed
                elif dq.rule_id == "not_saturated":
                    passed = float(dq.measured_value) <= float(threshold)
            adjusted.append(DQResult(dq.entity_id, dq.rule_id, rule["dimension"], severity,
                                     passed, dq.measured_value, dq.details))
        result.dq_results = adjusted
        error_ids = {dq.entity_id for dq in adjusted if not dq.passed and dq.severity == "error"}
        result.quarantine_reason = list(dict.fromkeys([
            *result.quarantine_reason,
            *(dq.rule_id for dq in adjusted if not dq.passed and dq.severity == "error"),
        ]))
        for entity in result.entities:
            failures = [dq.rule_id for dq in adjusted if dq.entity_id == (entity.signal_id or entity.image_id) and not dq.passed]
            entity.qc_flags = list(dict.fromkeys([*entity.qc_flags, *failures]))
            entity.qc_status = "fail" if (entity.signal_id or entity.image_id) in error_ids else "warn" if failures else "pass"
        return result

    @staticmethod
    def summarize(results: list[EntityResult]) -> dict[str, Any]:
        rules = [rule for item in results for rule in item.dq_results]
        return {
            "results": len(rules),
            "passed": sum(rule.passed for rule in rules),
            "failed": sum(not rule.passed for rule in rules),
            "by_dimension": {dimension: sum(rule.dimension == dimension and not rule.passed for rule in rules)
                             for dimension in ("completeness", "validity", "consistency", "uniqueness", "accuracy")},
            "by_severity": {severity: sum(rule.severity == severity and not rule.passed for rule in rules)
                            for severity in ("error", "warn")},
        }
