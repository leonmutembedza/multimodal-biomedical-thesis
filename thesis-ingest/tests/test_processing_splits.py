from thesis_ingest.processing.splits import discover_icbhi_splits, subject_split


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
    assert subject_split("patient-5", "v2") == subject_split("patient-5", "v2")
    assert subject_split("patient-5", "v2") in {"train", "validation", "test"}
