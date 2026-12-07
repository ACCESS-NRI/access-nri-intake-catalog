import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
import yaml

from access_nri_intake import nightly
from access_nri_intake.cli import _add_source_to_catalog, _parse_build_inputs

spec = importlib.util.spec_from_file_location(
    "nightly_control", Path(__file__).parents[1] / "bin/nightly/control.py"
)
assert spec is not None and spec.loader is not None
control = importlib.util.module_from_spec(spec)
spec.loader.exec_module(control)


def make_catalog(base, names=("example",), rows=10, invalid=()):
    source_dir = base / "source"
    source_dir.mkdir(parents=True)
    paths = []
    for name in names:
        table = source_dir / f"{name}.parquet"
        pl.DataFrame({"path": [str(base / "asset.nc")] * rows}).write_parquet(
            table, metadata={"access_nri_intake.invalid_assets": json.dumps(invalid)}
        )
        descriptor = source_dir / f"{name}.json"
        descriptor.write_text(
            json.dumps(
                {
                    "catalog_file": table.as_uri(),
                    "assets": {"column_name": "path", "format": "netcdf"},
                }
            )
        )
        paths.append(
            yaml.safe_dump({"sources": {name: {"args": {"obj": str(descriptor)}}}})
        )
    pl.DataFrame({"name": names, "yaml": paths}).write_parquet(
        base / "metacatalog.parquet"
    )
    (base / "asset.nc").touch()
    return base


@pytest.fixture
def sample_reader(monkeypatch):
    class Dataset:
        variables = {"tas": object()}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr(nightly.xr, "open_dataset", lambda *a, **k: Dataset())


def test_source_failure_is_fatal_in_strict_mode():
    def fail(**kwargs):
        raise ValueError("inaccessible data")

    manager = SimpleNamespace(load=fail)
    with pytest.raises(ValueError, match="inaccessible"):
        _add_source_to_catalog(
            manager, "load", {"name": "source"}, "unused", None, strict=True
        )
    with pytest.warns(UserWarning, match="continuing"):
        _add_source_to_catalog(manager, "load", {"name": "source"}, "unused", None)


def test_bad_metadata_is_fatal_in_strict_mode(tmp_path):
    metadata = tmp_path / "metadata.yaml"
    metadata.write_text("name: incomplete\n")
    config = tmp_path / "config.yaml"
    config.write_text(
        yaml.safe_dump(
            {"sources": [{"metadata_yaml": str(metadata), "path": [str(tmp_path)]}]}
        )
    )
    import jsonschema

    with pytest.raises(jsonschema.ValidationError):
        _parse_build_inputs([config], tmp_path, tmp_path, None, strict=True)


def test_validation_compares_raw_rows_and_samples(tmp_path, sample_reader):
    old = make_catalog(tmp_path / "old", rows=100)
    new = make_catalog(tmp_path / "new", rows=99)
    report = nightly.validate(new, {"example"}, old)
    assert report["rows"] == {"example": 99}
    assert report["previous_rows"] == {"example": 100}


@pytest.mark.parametrize("problem", ["missing", "removed", "drop", "invalid", "asset"])
def test_incomplete_candidates_fail(tmp_path, sample_reader, problem):
    old = make_catalog(
        tmp_path / "old",
        names=("example", "removed") if problem == "removed" else ("example",),
        rows=100,
    )
    new = make_catalog(
        tmp_path / "new",
        rows=50 if problem == "drop" else 100,
        invalid=["bad.nc"] if problem == "invalid" else [],
    )
    if problem == "asset":
        (new / "asset.nc").unlink()
    expected = {"example", "missing"} if problem == "missing" else {"example"}
    with pytest.raises(RuntimeError):
        nightly.validate(new, expected, old)


def test_promotion_rebases_paths_and_preserves_previous_pointer_on_conflict(tmp_path):
    public = tmp_path / "public"
    public.mkdir()
    baseline = public / "catalog.yaml"
    baseline.write_text("previous catalog")
    original_digest = nightly.digest(baseline)
    version = "v2026-12-06"
    candidate = make_catalog(tmp_path / "private" / f".{version}")
    (candidate / "catalog.yaml").write_text(
        yaml.safe_dump(
            {
                "sources": {
                    "access_nri_pq": {
                        "args": {
                            "path": str(
                                candidate.parent / "{{version}}/metacatalog.parquet"
                            )
                        }
                    }
                }
            }
        )
    )
    with pytest.raises(RuntimeError, match="changed"):
        nightly.publish(candidate, public, version, "wrong-digest")
    assert baseline.read_text() == "previous catalog"
    nightly.publish(candidate, public, version, original_digest)
    published = public / version
    paths = nightly.source_tables(published / "metacatalog.parquet")
    assert paths["example"] == published / "source/example.json"
    descriptor = json.loads(paths["example"].read_text())
    assert descriptor["catalog_file"] == (published / "source/example.parquet").as_uri()
    assert str(public) in baseline.read_text()
    assert str(tmp_path / "private") not in baseline.read_text()


def test_promotion_never_overwrites_existing_version(tmp_path):
    public = tmp_path / "public"
    public.mkdir()
    (public / "catalog.yaml").write_text("baseline")
    version = "v2026-12-06"
    (public / version).mkdir()
    with pytest.raises(RuntimeError, match="overwrite"):
        nightly.publish(
            tmp_path / "candidate",
            public,
            version,
            nightly.digest(public / "catalog.yaml"),
        )


@pytest.mark.parametrize("run_id", ["../1-1", "1-1;id", "$(id)", "1/1", "1-1\n"])
def test_controller_rejects_untrusted_run_ids(run_id):
    with pytest.raises(ValueError):
        control.valid_run(run_id)


def queued_run(tmp_path):
    run = tmp_path / "runs/1-1"
    run.mkdir(parents=True)
    control.write_json(
        run / "state.json",
        {
            "run_id": "1-1",
            "status": "queued",
            "job_id": "123.gadi-pbs",
            "created_at": control.time.time(),
        },
    )
    return run


@pytest.mark.parametrize("output", ["job_state = F\nExit_status = 0", "unknown"])
def test_pbs_disappearance_or_zero_exit_is_not_success(tmp_path, monkeypatch, output):
    run = queued_run(tmp_path)
    monkeypatch.setattr(
        control.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(
            returncode=1 if output == "unknown" else 0,
            stdout=output,
            stderr="Unknown Job Id",
        ),
    )
    assert control.refresh(run)["status"] == "failed"


def test_pbs_outage_keeps_job_active(tmp_path, monkeypatch):
    run = queued_run(tmp_path)
    monkeypatch.setattr(
        control.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(
            returncode=1, stdout="", stderr="cannot connect to server"
        ),
    )
    with pytest.raises(RuntimeError, match="Cannot determine"):
        control.refresh(run)
    assert control.state_for(run)["status"] == "queued"
    assert not (run / "result.json").exists()


def test_retry_reuses_existing_job(tmp_path, monkeypatch):
    queued_run(tmp_path)
    monkeypatch.setattr(
        control.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(
            returncode=0, stdout="job_state = R", stderr=""
        ),
    )
    state = control.submit(tmp_path, {}, "a" * 40, "1-1", "2026-12-06")
    assert state["job_id"] == "123.gadi-pbs"
    with pytest.raises(RuntimeError, match="earlier build"):
        control.submit(tmp_path, {}, "a" * 40, "2-1", "2026-12-06")


def test_missing_project_membership_is_fatal(monkeypatch):
    monkeypatch.setattr(control.os, "getgroups", lambda: [])
    with pytest.raises(RuntimeError, match="jk72"):
        control.preflight("gdata/jk72")


def test_ambiguous_submission_blocks_retries(tmp_path, monkeypatch):
    (tmp_path / "repository").mkdir()
    monkeypatch.setattr(control, "preflight", lambda storage: None)

    def fake_command(args, cwd=None):
        if args[0].endswith("qsub"):
            raise RuntimeError("submission connection lost")
        if args[1] == "rev-parse":
            return "a" * 40
        if args[1] == "worktree":
            directory = Path(args[-2]) / "bin"
            directory.mkdir(parents=True)
            (directory / "build_all.sh").write_text("#PBS -l storage=gdata/xp65\n")
        return ""

    monkeypatch.setattr(control, "command", fake_command)
    settings = {"analysis_module": "conda/analysis3-26.11"}
    state = control.submit(tmp_path, settings, "a" * 40, "1-1", "2026-12-06")
    assert state["status"] == "unresolved"
    assert not (tmp_path / "runs/1-1/result.json").exists()
    with pytest.raises(RuntimeError, match="earlier build"):
        control.submit(tmp_path, settings, "a" * 40, "1-2", "2026-12-06")


@pytest.mark.parametrize("publish_requested", [False, True])
def test_worker_with_real_netcdf_fixtures(
    tmp_path, test_data, monkeypatch, publish_requested
):
    from access_nri_intake import cli

    monkeypatch.setattr(cli, "_confirm_project_access", lambda projects: (True, ""))
    run = tmp_path / "run"
    config_dir = run / "code/config"
    config_dir.mkdir(parents=True)
    config = yaml.safe_load((test_data / "config/access-om2.yaml").read_text())
    for source in config["sources"]:
        source["metadata_yaml"] = str(test_data / source["metadata_yaml"])
        source["path"] = [str(test_data / p) for p in source["path"]]
        source["joblib_parallel_kwargs"] = {"n_jobs": 1}
    config_path = config_dir / "test.yaml"
    config_path.write_text(yaml.safe_dump(config))
    monkeypatch.setattr(
        nightly, "build_spec", lambda checkout: (["test.yaml"], "gdata/xp65")
    )
    public = tmp_path / "public"
    public.mkdir()
    cli.build(
        [
            str(config_path),
            "--build_base_path",
            str(public),
            "--catalog_base_path",
            str(public),
            "--use_parquet",
            "--version",
            "v2026-12-05",
            "--strict",
        ]
    )
    original = (public / "catalog.yaml").read_bytes()
    nightly.write_json(
        run / "state.json",
        {
            "public_path": str(public),
            "sha": "a" * 40,
            "version": "v2026-12-06",
            "publish": publish_requested,
            "analysis_module": "conda/analysis3-26.11",
        },
    )
    result = nightly.run_build(run)
    assert result["status"] == ("published" if publish_requested else "validated")
    assert result["validation"]["sources"] == len(config["sources"])
    if publish_requested:
        assert (public / "catalog.yaml").read_bytes() != original
        published = public / "v2026-12-06"
        expected = set(nightly.source_tables(published / "metacatalog.parquet"))
        nightly.validate(published, expected, public / "v2026-12-05")
    else:
        assert (public / "catalog.yaml").read_bytes() == original
        assert not (public / "v2026-12-06").exists()
        assert (run / "candidate/.v2026-12-06/metacatalog.parquet").exists()
    assert (run / "inputs.json").exists()
    snapshot_config = yaml.safe_load((run / "inputs/test.yaml").read_text())
    assert snapshot_config["sources"][0]["joblib_parallel_kwargs"]["n_jobs"] == 1
