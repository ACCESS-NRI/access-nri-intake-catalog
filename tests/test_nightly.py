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


def copy_profiles(checkout):
    target = checkout / "bin/nightly/profiles.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(
        (Path(__file__).parents[1] / "bin/nightly/profiles.json").read_bytes()
    )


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


def test_subset_compares_only_selected_sources(tmp_path, sample_reader):
    old = make_catalog(tmp_path / "old", names=("example", "other"), rows=100)
    new = make_catalog(tmp_path / "new", rows=99)
    report = nightly.validate(new, {"example"}, old, subset=True)
    assert report["rows"] == {"example": 99}
    assert report["previous_rows"] == {"example": 100}
    # Full validation must still reject the same incomplete catalog.
    with pytest.raises(RuntimeError, match="Sources disappeared"):
        nightly.validate(new, {"example"}, old)


@pytest.mark.parametrize(
    "problem", ["missing", "unexpected", "drop", "invalid", "asset"]
)
def test_subset_keeps_selected_source_checks(tmp_path, sample_reader, problem):
    old = make_catalog(tmp_path / "old", names=("example", "other"), rows=100)
    new = make_catalog(
        tmp_path / "new",
        names=("example", "unexpected") if problem == "unexpected" else ("example",),
        rows=50 if problem == "drop" else 100,
        invalid=["bad.nc"] if problem == "invalid" else [],
    )
    if problem == "asset":
        (new / "asset.nc").unlink()
    expected = {"example", "missing"} if problem == "missing" else {"example"}
    with pytest.raises(RuntimeError):
        nightly.validate(new, expected, old, subset=True)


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


@pytest.mark.parametrize("profile", ["../test", "shackleton;id", ""])
def test_unknown_profiles_are_rejected_before_submission(tmp_path, profile):
    with pytest.raises(ValueError, match="Invalid build profile"):
        control.submit(tmp_path, {}, "a" * 40, "1-1", "2026-12-09", profile)
    copy_profiles(tmp_path)
    with pytest.raises(ValueError, match="Unknown build profile"):
        nightly.build_spec(tmp_path, profile)
    assert not (tmp_path / "runs").exists()


def test_worker_rejects_unknown_profile_before_building(tmp_path):
    copy_profiles(tmp_path / "code")
    nightly.write_json(tmp_path / "state.json", {"profile": "unknown", "publish": True})
    with pytest.raises(ValueError, match="Unknown build profile"):
        nightly.run_build(tmp_path)
    assert not (tmp_path / "candidate").exists()


@pytest.mark.parametrize("profile", ["full", "shackleton", "cmip7"])
def test_profiles_agree_on_storage(profile):
    checkout = Path(__file__).parents[1]
    configs, storage = nightly.build_spec(checkout, profile)
    assert storage == control.storage_projects(checkout, profile)
    if profile == "shackleton":
        assert configs == ["romsiceshelf.yaml"]
        assert set(storage.split("+")) == {"gdata/xp65", "gdata/jk72"}
    if profile == "cmip7":
        assert configs == ["cmip7.yaml"]
        assert set(storage.split("+")) == {"gdata/xp65", "gdata/ib12", "gdata/im55"}


def test_workflow_choices_match_profile_definitions():
    checkout = Path(__file__).parents[1]
    definitions = json.loads((checkout / "bin/nightly/profiles.json").read_text())
    workflow = yaml.load(
        (checkout / ".github/workflows/catalog-nightly.yml").read_text(),
        Loader=yaml.BaseLoader,
    )
    choices = workflow["on"]["workflow_dispatch"]["inputs"]["profile"]["options"]
    assert set(choices) == set(definitions)


@pytest.mark.parametrize("profile", ["shackleton", "cmip7", "unknown"])
def test_subset_submission_is_small_and_never_publishable(
    tmp_path, monkeypatch, profile
):
    (tmp_path / "repository").mkdir()
    checked_storage = []
    monkeypatch.setattr(control, "preflight", checked_storage.append)

    def fake_command(args, cwd=None):
        if args[0].endswith("qsub"):
            return "123.gadi-pbs"
        if args[1] == "rev-parse":
            return "a" * 40
        if args[1] == "worktree":
            copy_profiles(Path(args[-2]))
        return ""

    monkeypatch.setattr(control, "command", fake_command)
    settings = {"analysis_module": "conda/analysis3-26.11", "publish": True}
    state = control.submit(tmp_path, settings, "a" * 40, "1-1", "2026-12-09", profile)
    if profile == "unknown":
        assert state["status"] == "failed"
        assert "Unknown build profile" in state["error"]
        assert state["job_id"] is None
        assert not (tmp_path / "runs/1-1/build.pbs").exists()
        return
    assert state["status"] == "queued"
    assert state["profile"] == profile
    assert state["publish"] is False
    definition = control.profile_settings(tmp_path / "runs/1-1/code", profile)
    assert checked_storage == [definition["storage"]]
    script = (tmp_path / "runs/1-1/build.pbs").read_text()
    for key in ["ncpus", "mem", "walltime"]:
        assert f"#PBS -l {key}={definition[key]}\n" in script
    control.write_json(tmp_path / "runs/1-1/result.json", {"status": "validated"})
    with pytest.raises(ValueError, match="different build profile"):
        control.submit(tmp_path, settings, "a" * 40, "1-1", "2026-12-09")


@pytest.mark.parametrize("profile", [None, "full", "shackleton", "cmip7"])
def test_subset_does_not_reset_full_catalog_freshness(tmp_path, profile):
    run = queued_run(tmp_path)
    state = control.state_for(run)
    if profile is not None:
        state["profile"] = profile
    control.write_json(run / "state.json", state)
    control.write_json(run / "result.json", {"status": "validated"})
    control.write_json(
        tmp_path / "settings.json", {"installed_at": control.time.time() - 72 * 3600}
    )
    report = control.poll(tmp_path)
    assert report["stale"] is (profile not in {None, "full"})
    assert report["runs"][0]["profile"] == profile
    for selected in ["shackleton", "cmip7"]:
        selected_report = control.poll(tmp_path, selected)
        assert selected_report["stale"] is (profile != selected)
        assert (selected_report["last_success"] is not None) is (profile == selected)


@pytest.mark.parametrize(
    "field,value",
    [
        ("ncpus", 0),
        ("ncpus", "4\necho bad"),
        ("mem", "16gb\necho bad"),
        ("walltime", "00:30:00\necho bad"),
        ("storage", "gdata/xp65\necho bad"),
    ],
)
def test_invalid_profile_resources_cannot_inject_pbs_script(tmp_path, field, value):
    definition = control.profile_settings(Path(__file__).parents[1], "cmip7")
    definition[field] = value
    with pytest.raises(ValueError):
        control.pbs_script(
            tmp_path, "conda/analysis3-26.11", definition["storage"], definition
        )


def test_ambiguous_submission_blocks_retries(tmp_path, monkeypatch):
    (tmp_path / "repository").mkdir()
    monkeypatch.setattr(control, "preflight", lambda storage: None)

    def fake_command(args, cwd=None):
        if args[0].endswith("qsub"):
            raise RuntimeError("submission connection lost")
        if args[1] == "rev-parse":
            return "a" * 40
        if args[1] == "worktree":
            copy_profiles(Path(args[-2]))
            directory = Path(args[-2]) / "bin"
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
@pytest.mark.parametrize("profile", ["full", "shackleton", "cmip7"])
def test_worker_with_real_netcdf_fixtures(
    tmp_path, test_data, monkeypatch, publish_requested, profile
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
    config_name = {
        "full": "test.yaml",
        "shackleton": "romsiceshelf.yaml",
        "cmip7": "cmip7.yaml",
    }[profile]
    config_path = config_dir / config_name
    config_path.write_text(yaml.safe_dump(config))
    script_dir = run / "code/bin"
    copy_profiles(run / "code")
    # The subset must not even read an unrelated, unavailable config.
    other = " unavailable.yaml" if profile != "full" else ""
    (script_dir / "build_all.sh").write_text(
        f"#PBS -l storage=gdata/xp65\nCONFIGS=( {config_name}{other} )\n"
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
    if profile == "cmip7":
        # CMIP7 loads existing NCI datastores. Exercise the same loader using
        # real, locally generated datastores instead of external NCI paths.
        config["builder"] = None
        for source in config["sources"]:
            name = yaml.safe_load(Path(source["metadata_yaml"]).read_text())["name"]
            source["path"] = [str(public / "v2026-12-05/source" / f"{name}.json")]
            source.pop("joblib_parallel_kwargs", None)
        config_path.write_text(yaml.safe_dump(config))
    nightly.write_json(
        run / "state.json",
        {
            "public_path": str(public),
            "sha": "a" * 40,
            "version": "v2026-12-06",
            "publish": publish_requested,
            "profile": profile,
            "analysis_module": "conda/analysis3-26.11",
        },
    )
    result = nightly.run_build(run)
    publish_enabled = publish_requested and profile == "full"
    assert result["status"] == ("published" if publish_enabled else "validated")
    assert result["profile"] == profile
    assert result["validation"]["sources"] == len(config["sources"])
    if publish_enabled:
        assert (public / "catalog.yaml").read_bytes() != original
        published = public / "v2026-12-06"
        expected = set(nightly.source_tables(published / "metacatalog.parquet"))
        nightly.validate(published, expected, public / "v2026-12-05")
    else:
        assert (public / "catalog.yaml").read_bytes() == original
        assert not (public / "v2026-12-06").exists()
        assert (run / "candidate/.v2026-12-06/metacatalog.parquet").exists()
    assert (run / "inputs.json").exists()
    inputs = json.loads((run / "inputs.json").read_text())
    assert inputs["profile"] == profile
    registry = run / "code/bin/nightly/profiles.json"
    assert inputs["sha256"][str(registry)] == nightly.digest(registry)
    snapshot_config = yaml.safe_load((run / "inputs" / config_name).read_text())
    if profile == "cmip7":
        assert snapshot_config["builder"] is None
    else:
        assert snapshot_config["sources"][0]["joblib_parallel_kwargs"]["n_jobs"] == 1
