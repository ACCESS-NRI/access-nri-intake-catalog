import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from access_nri_intake import nightly, nightly_cems as cems
from access_nri_intake.catalog.manager import CatalogManager
from access_nri_intake.catalog.translators import Era5Translator

MISSING = cems.ROOT + "v3-1/oper/ffmc/ffmc_era5_cems_v3-1_oper_19790101-19790131.nc"
RESTORED = cems.ROOT + "v4-0/oper/fwi/fwi_era5_cems_v4-0_oper_19790101-19790131.nc"
UNKNOWN = cems.ROOT + "v4-0/oper/ffmc/ffmc_era5_cems_v4-0_oper_20230101-20230131.nc"


@pytest.fixture
def asset_status(tmp_path, monkeypatch):
    """Model missing/restored remote files without changing real /g/data paths."""
    sample = tmp_path / "sample.nc"
    sample.touch()
    original = Path.stat
    original_exists = Path.exists
    available = original(sample)
    errors = {MISSING: FileNotFoundError(2, "No such file", MISSING)}

    def stat(path, *args, **kwargs):
        value = str(path)
        if value in errors:
            raise errors[value]
        if value.startswith("/g/data/"):
            return available
        return original(path, *args, **kwargs)

    def exists(path, *args, **kwargs):
        # Python 3.14's exists() does not dispatch through Path.stat().
        if not str(path).startswith("/g/data/"):
            return original_exists(path, *args, **kwargs)
        try:
            stat(path)
        except FileNotFoundError:
            return False
        return True

    class Dataset:
        variables = {"tas": object()}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(Path, "exists", exists)
    monkeypatch.setattr(nightly.xr, "open_dataset", lambda *a, **k: Dataset())
    return errors


def make_era5(base, test_data, paths=(MISSING,), unrelated=False):
    directory = base / "source"
    directory.mkdir(parents=True)
    normal = pl.read_csv(test_data / "esm_datastore/era5-rt52.csv").head(2)
    rows = normal.to_dicts()
    for value in paths:
        rows.append(
            rows[0]
            | {"path": value, "variable": "fwi" if value == RESTORED else "ffmc"}
        )
    table = directory / f"{cems.SOURCE}.parquet"
    pl.DataFrame(rows).write_parquet(
        table,
        metadata={"sentinel": "preserved", "access_nri_intake.invalid_assets": "[]"},
    )
    descriptor = json.loads((test_data / "esm_datastore/era5-rt52.json").read_text())
    descriptor["catalog_file"] = table.as_uri()
    descriptor_path = directory / f"{cems.SOURCE}.json"
    descriptor_path.write_text(json.dumps(descriptor))
    manager = CatalogManager(base / "metacatalog.parquet")
    manager.load(
        name=cems.SOURCE,
        description="ERA5",
        path=str(descriptor_path),
        metadata={},
        translator=Era5Translator,
    )
    if unrelated:
        other = directory / "unrelated.parquet"
        normal.write_parquet(other)
        descriptor["catalog_file"] = other.as_uri()
        other_json = other.with_suffix(".json")
        other_json.write_text(json.dumps(descriptor))
        manager.load(
            name="unrelated",
            description="Unrelated",
            path=str(other_json),
            metadata={},
            translator=Era5Translator,
        )
    manager.save()
    return base


def test_allowlist_matches_the_exact_retained_trial_manifest():
    paths = cems.known_paths()
    assert len(paths) == 14392
    assert hashlib.sha256(("\n".join(sorted(paths)) + "\n").encode()).hexdigest() == (
        "0a74dda3b6f2bf4e62b347e32f328069bc861b38cec9cf03dc95733fe3feb108"
    )
    assert MISSING in paths and RESTORED in paths and UNKNOWN not in paths


def test_expanding_the_allowlist_requires_a_reviewed_manifest(monkeypatch):
    monkeypatch.setitem(cems.MONTHS, "v4-0", 524)
    with pytest.raises(RuntimeError, match="differs from the reviewed trial"):
        cems.known_paths.__wrapped__()


def test_missing_path_policy_is_limited_to_cems(asset_status):
    unrelated = "/g/data/rt52/era5/unrelated.nc"
    asset_status[unrelated] = FileNotFoundError(2, "No such file", unrelated)
    assert cems.missing_paths([MISSING, unrelated]) == {MISSING}


def test_filter_preserves_restored_files_footer_and_other_sources(
    tmp_path, test_data, asset_status
):
    candidate = make_era5(
        tmp_path / "new", test_data, (MISSING, RESTORED), unrelated=True
    )
    before = pl.read_parquet(candidate / "metacatalog.parquet")
    other = candidate / "source/unrelated.parquet"
    other_bytes = other.read_bytes()
    report = nightly.exclude_missing_cems(candidate)
    assert report["excluded_rows"] == 1
    assert report["excluded_paths"] == [MISSING]
    table = candidate / f"source/{cems.SOURCE}.parquet"
    frame = pl.read_parquet(table)
    assert MISSING not in frame["path"] and RESTORED in frame["path"]
    assert pl.read_parquet_metadata(table)["sentinel"] == "preserved"
    assert pl.read_parquet_metadata(table)["access_nri_intake.invalid_assets"] == "[]"
    assert other.read_bytes() == other_bytes
    after = pl.read_parquet(candidate / "metacatalog.parquet")
    assert before.filter(pl.col("name") == "unrelated").equals(
        after.filter(pl.col("name") == "unrelated")
    )
    variables = (
        after.filter(pl.col("name") == cems.SOURCE)["variable"].explode().to_list()
    )
    assert "ffmc" not in variables and "fwi" in variables
    assert json.loads((candidate / "cems-exclusions.json").read_text()) == report


def test_new_missing_cems_and_permission_errors_are_not_exempt(
    tmp_path, test_data, asset_status
):
    candidate = make_era5(tmp_path / "new", test_data, (MISSING, UNKNOWN))
    table = candidate / f"source/{cems.SOURCE}.parquet"
    original = table.read_bytes()
    asset_status[UNKNOWN] = FileNotFoundError(2, "No such file", UNKNOWN)
    with pytest.raises(RuntimeError, match="Unapproved missing CEMS"):
        nightly.exclude_missing_cems(candidate)
    assert table.read_bytes() == original
    del asset_status[UNKNOWN]
    asset_status[MISSING] = PermissionError(MISSING)
    with pytest.raises(PermissionError):
        nightly.exclude_missing_cems(candidate)
    assert table.read_bytes() == original


def test_available_cems_are_not_excluded(tmp_path, test_data, asset_status):
    del asset_status[MISSING]
    candidate = make_era5(tmp_path / "new", test_data, (MISSING, UNKNOWN))
    table = candidate / f"source/{cems.SOURCE}.parquet"
    original = table.read_bytes()
    assert nightly.exclude_missing_cems(candidate)["excluded_rows"] == 0
    assert table.read_bytes() == original


def test_count_guard_accounts_only_for_known_missing_rows(
    tmp_path, test_data, asset_status
):
    previous = make_era5(tmp_path / "old", test_data)
    candidate = make_era5(tmp_path / "new", test_data)
    nightly.exclude_missing_cems(candidate)
    report = nightly.validate(candidate, {cems.SOURCE}, previous)
    assert report["previous_rows"][cems.SOURCE] == 3
    assert report["previous_known_missing_rows"][cems.SOURCE] == 1
    assert report["rows"][cems.SOURCE] == 2
    table = candidate / f"source/{cems.SOURCE}.parquet"
    pl.read_parquet(table).head(1).write_parquet(table)
    with pytest.raises(RuntimeError, match="Unexpected row decrease"):
        nightly.validate(candidate, {cems.SOURCE}, previous)


def test_unknown_missing_baseline_rows_are_not_subtracted(
    tmp_path, test_data, asset_status
):
    previous = make_era5(tmp_path / "old", test_data, (MISSING, UNKNOWN))
    candidate = make_era5(tmp_path / "new", test_data, paths=())
    asset_status[UNKNOWN] = FileNotFoundError(2, "No such file", UNKNOWN)
    with pytest.raises(RuntimeError, match="Unexpected row decrease.*3 -> 2"):
        nightly.validate(candidate, {cems.SOURCE}, previous)


def test_exclusion_cannot_empty_era5(tmp_path, test_data, asset_status):
    candidate = make_era5(tmp_path / "new", test_data)
    table = candidate / f"source/{cems.SOURCE}.parquet"
    pl.read_parquet(table).filter(pl.col("path") == MISSING).write_parquet(table)
    before = table.read_bytes()
    with pytest.raises(RuntimeError, match="would empty the ERA5 source"):
        nightly.exclude_missing_cems(candidate)
    assert table.read_bytes() == before


def test_relative_parquet_reference_and_unsupported_format(
    tmp_path, test_data, asset_status
):
    candidate = make_era5(tmp_path / "new", test_data)
    path = candidate / f"source/{cems.SOURCE}.json"
    descriptor = json.loads(path.read_text())
    descriptor["catalog_file"] = f"{cems.SOURCE}.parquet"
    path.write_text(json.dumps(descriptor))
    assert nightly.exclude_missing_cems(candidate)["excluded_rows"] == 1
    assert nightly.validate(candidate, {cems.SOURCE}, None)["rows"][cems.SOURCE] == 2
    descriptor["catalog_file"] = f"{cems.SOURCE}.csv"
    path.write_text(json.dumps(descriptor))
    with pytest.raises(RuntimeError, match="Expected parquet source"):
        nightly.exclude_missing_cems(candidate)


def test_already_corrected_upstream_and_previous_catalogs(
    tmp_path, test_data, asset_status
):
    previous = make_era5(tmp_path / "old", test_data)
    candidate = make_era5(tmp_path / "new", test_data, paths=())
    assert nightly.exclude_missing_cems(candidate)["excluded_rows"] == 0
    report = nightly.validate(candidate, {cems.SOURCE}, previous)
    assert report["previous_known_missing_rows"][cems.SOURCE] == 1
    nightly.exclude_missing_cems(previous)
    report = nightly.validate(candidate, {cems.SOURCE}, previous)
    assert report["previous_known_missing_rows"][cems.SOURCE] == 0


def test_validation_rejects_unfiltered_or_other_missing_assets(
    tmp_path, test_data, asset_status
):
    candidate = make_era5(tmp_path / "new", test_data)
    with pytest.raises(RuntimeError, match="still contains"):
        nightly.validate(candidate, {cems.SOURCE}, None)
    nightly.exclude_missing_cems(candidate)
    table = candidate / f"source/{cems.SOURCE}.parquet"
    other_path = pl.read_parquet(table)["path"][0]
    asset_status[other_path] = FileNotFoundError(2, "No such file", other_path)
    with pytest.raises(RuntimeError, match="Representative asset missing"):
        nightly.validate(candidate, {cems.SOURCE}, None)


def test_exclusion_cannot_rewrite_referenced_public_datastore(
    tmp_path, test_data, asset_status
):
    original = make_era5(tmp_path / "public", test_data)
    candidate = tmp_path / "new"
    candidate.mkdir()
    (candidate / "metacatalog.parquet").write_bytes(
        (original / "metacatalog.parquet").read_bytes()
    )
    table = original / f"source/{cems.SOURCE}.parquet"
    original_bytes = table.read_bytes()
    with pytest.raises(RuntimeError, match="private candidate"):
        nightly.exclude_missing_cems(candidate)
    assert table.read_bytes() == original_bytes
