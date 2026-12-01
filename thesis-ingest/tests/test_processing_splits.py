import pytest

from thesis_ingest.processing.splits import (
    audit_gold_splits,
    discover_icbhi_splits,
    subject_split,
)


def test_icbhi_split_listing_is_discovered_without_fixed_filename(tmp_path):
    (tmp_path / "fold_train_test.txt").write_text(
        "101_1b1_Al_sc_Meditron train\n101_2b2_Ar_mc_LittC2SE testing\n",
        encoding="utf-8",
    )
    assert discover_icbhi_splits(tmp_path) == {
        "101_1b1_Al_sc_Meditron": "train",
        "101_2b2_Ar_mc_LittC2SE": "test",
    }


def test_subject_split_is_stable_for_every_record_of_a_subject():
    assert subject_split("patient-5", "v2") == subject_split("patient-5", "v3")
    assert subject_split("patient-5", "v2") in {"train", "validation", "test"}


def test_gold_split_audit_checks_subject_identity_and_duplicate_payloads():
    first = "patient-0"
    second = next(f"patient-{index}" for index in range(1, 100)
                  if subject_split(f"patient-{index}") != subject_split(first))
    records = [
        ("a", first, "duplicate", None, None),
        ("b", second, "duplicate", None, None),
        ("c", first, "other", None, None),
        ("d", first, "other", None, None),
        ("e", None, "unknown-subject", None, None),
        ("f", first, None, None, None),
    ]
    assert set(audit_gold_splits(records)) == {"a", "b", "e", "f"}
    records[0] = ("a", first, "duplicate", subject_split(first), 1)
    assert set(audit_gold_splits(records)) == {"b", "e", "f"}
    records[1] = ("b", second, "duplicate", subject_split(second), 2)
    with pytest.raises(ValueError, match="Existing Gold artifacts fail"):
        audit_gold_splits(records)


def test_gold_split_audit_rejects_an_existing_noncanonical_split():
    subject = "patient-5"
    wrong = "test" if subject_split(subject) == "train" else "train"
    with pytest.raises(ValueError, match="Existing Gold artifacts fail"):
        audit_gold_splits([("old", subject, "digest", wrong, 1)])
