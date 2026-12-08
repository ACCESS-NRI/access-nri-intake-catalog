"""Snapshot, build and validate an unpublished nightly catalog inside PBS."""

import hashlib
import importlib.metadata
import json
import os
import re
import shlex
import sys
import traceback
from pathlib import Path
from urllib.parse import unquote, urlsplit

import polars as pl
import xarray as xr
import yaml

from access_nri_intake import nightly_cems
from access_nri_intake.catalog.manager import CatalogManager
from access_nri_intake.catalog.translators import Era5Translator
from access_nri_intake.cli import build, concretize
from access_nri_intake.utils import get_versioned_schema, load_metadata_yaml


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def local_path(value):
    parsed = urlsplit(value)
    if parsed.scheme == "file" and parsed.netloc in {"", "localhost"}:
        return Path(unquote(parsed.path))
    if parsed.scheme:
        raise RuntimeError(f"Expected a local catalog asset: {value}")
    return Path(value)


def build_spec(checkout, profile="full"):
    """Resolve named subsets; keep the manual script authoritative for full builds."""
    profiles = json.loads((checkout / "bin/nightly/profiles.json").read_text())
    if profile not in profiles:
        raise ValueError("Unknown build profile: " + profile)
    if profile != "full":
        return profiles[profile]["configs"], profiles[profile]["storage"]
    script = (checkout / "bin/build_all.sh").read_text()
    configs = shlex.split(re.search(r"^CONFIGS=\((.*?)\)", script, re.M).group(1))
    storage = re.search(r"^#PBS -l storage=(\S+)", script, re.M).group(1)
    return configs, storage


def snapshot(checkout, run, profile="full"):
    configs, storage = build_spec(checkout, profile)
    directory = run / "inputs"
    directory.mkdir()
    expected = []
    paths = []
    profile_path = checkout / "bin/nightly/profiles.json"
    manifest = {str(profile_path): digest(profile_path)}
    for name in configs:
        config_path = checkout / "config" / name
        config = yaml.safe_load(config_path.read_text())
        for source in config["sources"]:
            if config.get("builder"):
                # multiprocessing.cpu_count() can see an entire shared PBS node.
                # Respect our allocation even when a builder defaults to all CPUs.
                allocation = max(1, int(os.environ.get("PBS_NCPUS", "1")))
                parallel = source.setdefault("joblib_parallel_kwargs", {})
                requested = parallel.get("n_jobs", allocation)
                parallel["n_jobs"] = (
                    min(requested, allocation) if requested > 0 else allocation
                )
            metadata_path = Path(source["metadata_yaml"])
            # Repo-owned metadata must come from the same immutable checkout.
            prefix = "/g/data/xp65/admin/access-nri-intake-catalog/"
            if str(metadata_path).startswith(prefix):
                metadata_path = checkout / str(metadata_path)[len(prefix) :]
            raw = metadata_path.read_bytes()
            metadata = yaml.safe_load(raw)
            load_metadata_yaml(
                metadata_path, get_versioned_schema(metadata.get("schema_version"))
            )
            expected.append(metadata["name"])
            target = directory / f"metadata-{len(expected)}.yaml"
            target.write_bytes(raw)
            manifest[str(metadata_path)] = hashlib.sha256(raw).hexdigest()
            source["metadata_yaml"] = str(target)
            for path in source["path"]:
                p = Path(path)
                if not p.exists() or not os.access(p, os.R_OK):
                    raise RuntimeError(f"Required source is unavailable: {path}")
        target = directory / name
        target.write_text(yaml.safe_dump(config))
        manifest[str(config_path)] = digest(config_path)
        paths.append(str(target))
    if len(expected) != len(set(expected)):
        raise RuntimeError("Duplicate source names in nightly inputs")
    write_json(
        run / "inputs.json",
        {
            "profile": profile,
            "configs": configs,
            "sha256": manifest,
            "expected": expected,
            "storage": storage,
        },
    )
    return paths, set(expected)


def check_counts(previous, current, maximum_drop):
    removed = set(previous) - set(current)
    if removed:
        raise RuntimeError(f"Sources disappeared: {sorted(removed)}")
    for name, count in current.items():
        if count <= 0:
            raise RuntimeError(f"Empty source: {name}")
        old = previous.get(name, 0)
        if old and count < old * (1 - maximum_drop):
            raise RuntimeError(f"Unexpected row decrease for {name}: {old} -> {count}")


def source_tables(catalog):
    frame = pl.read_parquet(catalog)
    paths = {}
    # The metacatalog stores serialized Intake YAML, not a filename, in `yaml`.
    for name, serialized in frame.select("name", "yaml").unique().iter_rows():
        source = yaml.safe_load(serialized)["sources"][name]
        path = local_path(source["args"]["obj"])
        if name in paths and paths[name] != path:
            raise RuntimeError(f"Conflicting datastore references for {name}")
        paths[name] = path
    return paths


def source_table(path):
    descriptor = json.loads(path.read_text())
    table = local_path(descriptor["catalog_file"])
    if not table.is_absolute():
        table = path.parent / table
    if table.suffix != ".parquet":
        raise RuntimeError(f"Expected parquet source: {table}")
    return descriptor, table


def cems_missing_rows(path, *, reject_unknown=True):
    """Find missing allowlisted files, retaining original strings for filtering."""
    descriptor, table = source_table(path)
    column = descriptor["assets"]["column_name"]
    paths = (
        pl.scan_parquet(table)
        .select(column)
        .filter(pl.col(column).str.contains(nightly_cems.ROOT, literal=True))
        .collect()[column]
        .to_list()
    )
    canonical = {value: str(local_path(value)) for value in paths}
    missing = nightly_cems.missing_paths(
        canonical.values(), reject_unknown=reject_unknown
    )
    excluded = {value for value, path in canonical.items() if path in missing}
    return excluded, sum(value in excluded for value in paths)


def exclude_missing_cems(candidate):
    """Filter only approved absent CEMS files and refresh ERA5 search metadata."""
    catalog = candidate / "metacatalog.parquet"
    frame = pl.read_parquet(catalog)
    source_rows = frame.filter(pl.col("name") == nightly_cems.SOURCE)
    if source_rows.is_empty():
        return {}
    path = source_tables(catalog)[nightly_cems.SOURCE]
    descriptor, table = source_table(path)
    # A retained build must be copied and rebased first. Never rewrite its
    # original datastore or a referenced public/previous-version file.
    if not table.resolve().is_relative_to(candidate.resolve()):
        raise RuntimeError("CEMS filtering requires a private candidate datastore")
    excluded, count = cems_missing_rows(path)
    report = {
        "source": nightly_cems.SOURCE,
        "manifest_sha256": nightly_cems.MANIFEST_SHA256,
        "excluded_rows": count,
        "excluded_paths": sorted(excluded),
    }
    if not excluded:
        write_json(candidate / "cems-exclusions.json", report)
        return report
    column = descriptor["assets"]["column_name"]
    kept = pl.read_parquet(table).filter(~pl.col(column).is_in(excluded))
    if kept.is_empty():
        raise RuntimeError("CEMS exclusion would empty the ERA5 source")
    temporary = table.with_suffix(".tmp.parquet")
    kept.write_parquet(temporary, metadata=pl.read_parquet_metadata(table))
    temporary.replace(table)

    entry = yaml.safe_load(source_rows["yaml"][0])["sources"][nightly_cems.SOURCE]
    # Keep the filtered parquet as-is (including its invalid-asset metadata).
    # CatalogManager still saves the metacatalog as parquet from its path suffix.
    manager = CatalogManager(path=catalog, use_parquet=False)
    manager.load(
        name=nightly_cems.SOURCE,
        description=entry["description"],
        path=str(path),
        metadata=entry["metadata"],
        translator=Era5Translator,
    )
    manager.save()
    write_json(candidate / "cems-exclusions.json", report)
    return report


def inspect_source(path, sample):
    descriptor, table = source_table(path)
    lf = pl.scan_parquet(table)
    count = lf.select(pl.len()).collect().item()
    if count == 0:
        raise RuntimeError(f"Empty datastore: {path}")
    if sample:
        column = descriptor["assets"]["column_name"]
        asset = local_path(lf.select(column).head(1).collect().item())
        if not asset.exists():
            raise RuntimeError(f"Representative asset missing: {asset}")
        fmt = descriptor["assets"].get("format")
        if fmt == "netcdf":
            with xr.open_dataset(asset, decode_times=False) as dataset:
                if not dataset.variables:
                    raise RuntimeError(f"Representative dataset is empty: {asset}")
        elif fmt == "zarr":
            with xr.open_zarr(asset, decode_times=False) as dataset:
                if not dataset.variables:
                    raise RuntimeError(f"Representative dataset is empty: {asset}")
        else:
            raise RuntimeError(f"No representative reader for asset format {fmt!r}")
    invalid = json.loads(
        pl.read_parquet_metadata(table).get("access_nri_intake.invalid_assets", "[]")
    )
    return count, set(invalid)


def validate(candidate, expected, previous, maximum_drop=0.01, *, subset=False):
    current_tables = source_tables(candidate / "metacatalog.parquet")
    if set(current_tables) != expected:
        raise RuntimeError(
            f"Source mismatch: missing={sorted(expected - set(current_tables))}, unexpected={sorted(set(current_tables) - expected)}"
        )
    previous_tables = (
        source_tables(previous / "metacatalog.parquet") if previous else {}
    )
    if subset:
        # Only the selected inputs are in scope; still require every expected
        # source and apply all asset and row-count checks to those sources.
        previous_tables = {
            name: path for name, path in previous_tables.items() if name in expected
        }
    counts, old_counts, count_adjustments = {}, {}, {}
    for name, path in current_tables.items():
        if name == nightly_cems.SOURCE:
            remaining, _ = cems_missing_rows(path)
            if remaining:
                raise RuntimeError(
                    "Candidate still contains approved missing CEMS assets"
                )
        count, invalid = inspect_source(path, sample=True)
        old_invalid = set()
        if name in previous_tables:
            old_counts[name], old_invalid = inspect_source(
                previous_tables[name], sample=False
            )
            if name == nightly_cems.SOURCE:
                _, count_adjustments[name] = cems_missing_rows(
                    previous_tables[name], reject_unknown=False
                )
        if invalid - old_invalid:
            raise RuntimeError(
                f"New invalid assets in {name}: {len(invalid - old_invalid)}"
            )
        counts[name] = count
    removed = set(previous_tables) - set(current_tables)
    if removed:
        raise RuntimeError(f"Sources disappeared: {sorted(removed)}")
    comparison_counts = {
        name: count - count_adjustments.get(name, 0)
        for name, count in old_counts.items()
    }
    check_counts(comparison_counts, counts, maximum_drop)
    return {
        "sources": len(counts),
        "rows": counts,
        "previous_rows": old_counts,
        "previous_known_missing_rows": count_adjustments,
    }


def publish(candidate, public, version, previous_digest):
    """Move the validated candidate onto the public filesystem before promotion."""
    if digest(public / "catalog.yaml") != previous_digest:
        raise RuntimeError(
            "Public catalog changed during the build; refusing promotion"
        )
    hidden = public / f".{version}"
    if hidden.exists() or (public / version).exists():
        raise RuntimeError("Version already exists; automatic overwrite is forbidden")
    old_prefix, new_prefix = str(candidate), str(hidden)
    metacat = candidate / "metacatalog.parquet"
    pl.read_parquet(metacat).with_columns(
        pl.col("yaml").str.replace(old_prefix, new_prefix, literal=True)
    ).write_parquet(metacat)
    for path in (candidate / "source").glob("*.json"):
        data = json.loads(path.read_text())
        data["catalog_file"] = data["catalog_file"].replace(old_prefix, new_prefix, 1)
        path.write_text(json.dumps(data))
    descriptor = candidate / "catalog.yaml"
    data = yaml.safe_load(descriptor.read_text())
    for source in data["sources"].values():
        source["args"]["path"] = source["args"]["path"].replace(
            str(candidate.parent), str(public), 1
        )
    descriptor.write_text(yaml.safe_dump(data))
    # Both trees live on xp65. Preserve public readability after leaving private staging.
    for path in candidate.rglob("*"):
        path.chmod(0o755 if path.is_dir() else 0o644)
    candidate.chmod(0o755)
    candidate.rename(hidden)
    concretize(
        [
            "--build_base_path",
            str(public),
            "--catalog_base_path",
            str(public),
            "--version",
            version,
            "--catalog_file",
            "metacatalog.parquet",
        ]
    )


def run_build(run):
    state = json.loads((run / "state.json").read_text())
    profile = state.get("profile", "full")
    checkout = run / "code"
    build_spec(checkout, profile)  # Reject unknown profiles before creating output.
    # Independent of the controller/settings: a subset can never be published.
    publish_enabled = state["publish"] and profile == "full"
    public = Path(state["public_path"])
    candidate_base = run / "candidate"
    candidate_base.mkdir()
    candidate = candidate_base / f".{state['version']}"
    baseline = public / "catalog.yaml"
    original = baseline.read_bytes()
    (run / "previous-catalog.yaml").write_bytes(original)
    previous_digest = hashlib.sha256(original).hexdigest()
    descriptor = yaml.safe_load(original)
    previous_version = descriptor["sources"]["access_nri_pq"]["parameters"]["version"][
        "default"
    ]
    # VersionHandler may rename catalog.yaml when compatibility changes, even
    # with --no_concretize. Give it a private baseline and a read-only reference
    # to the previous sources for reuse; never the live descriptor directory.
    (candidate_base / "catalog.yaml").write_bytes(original)
    (candidate_base / previous_version).symlink_to(
        public / previous_version, target_is_directory=True
    )
    configs, expected = snapshot(checkout, run, profile)
    write_json(
        run / "environment.json",
        {
            "python": sys.version,
            "commit": state["sha"],
            "module": state["analysis_module"],
            "profile": profile,
            "packages": {
                d.metadata["Name"]: d.version
                for d in importlib.metadata.distributions()
            },
        },
    )
    build(
        [
            *configs,
            "--build_base_path",
            str(candidate_base),
            "--catalog_base_path",
            str(candidate_base),
            "--version",
            state["version"],
            "--use_parquet",
            "--no_concretize",
            "--strict",
            *(["--no-reuse"] if profile != "full" else []),
        ]
    )
    exclusions = exclude_missing_cems(candidate)
    report = validate(
        candidate, expected, public / previous_version, subset=profile != "full"
    )
    report["profile"] = profile
    report["exclusions"] = {
        k: v for k, v in exclusions.items() if k != "excluded_paths"
    }
    write_json(run / "validation.json", report)
    if publish_enabled:
        publish(candidate, public, state["version"], previous_digest)
    return {
        "status": "published" if publish_enabled else "validated",
        "profile": profile,
        "validation": report,
    }


def main():
    os.umask(0o022)
    run = Path(sys.argv[1]).resolve()
    try:
        result = run_build(run)
    except Exception as exc:
        traceback.print_exc()
        write_json(run / "result.json", {"status": "failed", "error": str(exc)})
        raise
    write_json(run / "result.json", result)


if __name__ == "__main__":
    main()
