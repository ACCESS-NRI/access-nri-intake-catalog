#!/usr/bin/python3
"""Restricted SSH endpoint. Standard library only, including on Gadi Python 3.6.

Install a reviewed copy outside the checkout. The SSH key can submit only the
current trusted branch, read bounded logs/status, and acknowledge finished runs.
Publication is controlled by an owner-managed settings.json, never SSH arguments.
"""

# ruff: noqa: UP021, UP022
# Gadi login nodes use Python 3.6: keep universal_newlines and explicit PIPEs.

import argparse
import datetime
import fcntl
import grp
import json
import os
import re
import shlex
import shutil
import subprocess
import time
from pathlib import Path

REPOSITORY = "https://github.com/ACCESS-NRI/access-nri-intake-catalog.git"
SUBMISSION_TIMEOUT = 600
SUBMIT_ARGUMENTS = {3, 4}
TERMINAL = {"failed", "validated", "published"}
PUBLIC = "/g/data/xp65/public/apps/access-nri-intake-catalog"


def command(args, cwd=None):
    result = subprocess.run(
        args,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "Command failed: " + args[0])
    return result.stdout.strip()


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def valid_run(value):
    if not re.fullmatch(r"[0-9]{1,20}-[0-9]{1,4}", value):
        raise ValueError("Invalid GitHub run ID/attempt")
    return value


def state_for(run):
    state = json.loads((run / "state.json").read_text())
    result = run / "result.json"
    if result.exists():
        state.update(json.loads(result.read_text()))
    return state


def valid_profile(profile):
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", profile):
        raise ValueError("Invalid build profile name")
    return profile


def profile_settings(code, profile):
    """Read definitions only from the verified commit's immutable worktree."""
    profiles = json.loads((code / "bin/nightly/profiles.json").read_text())
    if profile not in profiles:
        raise ValueError("Unknown build profile: " + profile)
    return profiles[profile]


def storage_projects(code, profile="full"):
    definition = profile_settings(code, profile)
    if profile != "full":
        return definition["storage"]
    script = (code / "bin/build_all.sh").read_text()
    return re.search(r"^#PBS -l storage=(\S+)", script, re.M).group(1)


def preflight(storage):
    memberships = {grp.getgrgid(g).gr_name for g in os.getgroups()}
    projects = {item.split("/", 1)[1] for item in storage.split("+")}
    missing = sorted(projects - memberships)
    unavailable = sorted(
        p for p in projects if not os.access("/g/data/" + p, os.R_OK | os.X_OK)
    )
    if missing or unavailable:
        raise RuntimeError(
            f"Required project access missing: memberships={missing}; storage={unavailable}"
        )


def refresh(run):
    state = state_for(run)
    if state["status"] in TERMINAL:
        return state
    if not state.get("job_id"):
        if time.time() - state["created_at"] > SUBMISSION_TIMEOUT:
            raise RuntimeError(
                "Submission is unresolved; inspect run " + state["run_id"]
            )
        return state
    result = subprocess.run(
        ["/opt/pbs/default/bin/qstat", "-xf", state["job_id"]],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
        check=False,
    )
    if result.returncode:
        if "Unknown Job Id" not in result.stderr:
            raise RuntimeError("Cannot determine PBS status: " + result.stderr)
        error = "PBS job disappeared without a verified build result"
    elif re.search(r"job_state\s*=\s*F\b", result.stdout):
        error = (
            "PBS job finished without a verified build result: " + result.stdout[-2000:]
        )
    else:
        # A stalled job is an alert, never proof that it is safe to submit another.
        if time.time() - state["created_at"] > 18 * 3600:
            raise RuntimeError(
                "PBS job has exceeded 18 hours; inspect " + state["job_id"]
            )
        return state
    # Worker may have written its result during qstat. Never overwrite it.
    if not (run / "result.json").exists():
        write_json(run / "result.json", {"status": "failed", "error": error})
    return state_for(run)


def pbs_script(run, module, storage, resources):
    """Render the same pinned worker launch for full and subset builds."""
    if not re.fullmatch(r"conda/analysis3-\d\d\.\d\d", module):
        raise ValueError("Use a versioned analysis3 module")
    if type(resources["ncpus"]) is not int or resources["ncpus"] <= 0:
        raise ValueError("Profile ncpus must be a positive integer")
    if not re.fullmatch(r"[1-9][0-9]*(?:mb|gb)", resources["mem"]):
        raise ValueError("Invalid profile memory request")
    if not re.fullmatch(r"[0-9]{2}:[0-5][0-9]:[0-5][0-9]", resources["walltime"]):
        raise ValueError("Invalid profile walltime request")
    if not re.fullmatch(r"gdata/[a-z0-9]+(?:\+gdata/[a-z0-9]+)*", storage):
        raise ValueError("Invalid profile storage request")
    quoted_run = shlex.quote(str(run))
    return "\n".join(
        [
            "#!/bin/bash",
            "#PBS -P iq82",
            "#PBS -q normal",
            "#PBS -l ncpus=" + str(resources["ncpus"]),
            "#PBS -l mem=" + resources["mem"],
            "#PBS -l walltime=" + resources["walltime"],
            "#PBS -l jobfs=10gb",
            "#PBS -l storage=" + storage,
            "#PBS -j oe",
            "#PBS -W umask=0022",
            "#PBS -W block=false",
            "set -eo pipefail",
            "source /etc/profile.d/modules.sh",
            "module purge",
            "module use /apps/Modules/modulefiles /g/data/xp65/public/modules",
            "module load openmpi",
            "export PYTHONNOUSERSITE=1",
            "export POLARS_MAX_THREADS=${PBS_NCPUS:-1}",
            "export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1",
            "export PYTHONPATH=" + quoted_run + "/code/src",
            "cd " + quoted_run,
            "/g/data/xp65/public/apps/med_conda_scripts/"
            + module.split("/")[1]
            + ".d/bin/python -m access_nri_intake.nightly "
            + quoted_run,
            "",
        ]
    )


def submit(  # noqa: PLR0912, PLR0913, PLR0917
    root, settings, sha, run_id, date, profile="full"
):
    valid_profile(profile)
    valid_run(run_id)
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("Expected a complete Git commit SHA")
    parsed_date = datetime.datetime.strptime(date, "%Y-%m-%d").date()
    if parsed_date.isoformat() != date:
        raise ValueError("Expected YYYY-MM-DD")
    runs = root / "runs"
    runs.mkdir(exist_ok=True)
    run = runs / run_id
    if run.exists():
        state = refresh(run)
        if state.get("profile", "full") != profile:
            raise ValueError("Run already exists with a different build profile")
        return state
    for previous in runs.iterdir():
        if (previous / "state.json").exists():
            state = refresh(previous)
            if state["status"] not in TERMINAL:
                raise RuntimeError(
                    "An earlier build is still active: " + state["run_id"]
                )
    checkout = root / "repository"
    if not checkout.exists():
        command(["git", "clone", "--no-checkout", REPOSITORY, str(checkout)])
    trusted_ref = settings.get("trusted_ref", "main")
    if not re.fullmatch(r"[a-zA-Z0-9_./-]+", trusted_ref) or trusted_ref.startswith(
        "-"
    ):
        raise ValueError("Invalid trusted ref in settings")
    command(["git", "fetch", "origin", trusted_ref], cwd=str(checkout))
    if command(["git", "rev-parse", "FETCH_HEAD"], cwd=str(checkout)) != sha:
        raise ValueError("Requested commit is not the current trusted branch")
    run.mkdir()
    state = {
        "run_id": run_id,
        "sha": sha,
        "version": "v" + date,
        "created_at": time.time(),
        "status": "preflight",
        "job_id": None,
        "analysis_module": settings["analysis_module"],
        "profile": profile,
        "publish": settings.get("publish", False) and profile == "full",
        "public_path": PUBLIC,
    }
    write_json(run / "state.json", state)
    submission_started = False
    try:
        command(
            ["git", "worktree", "add", "--detach", str(run / "code"), sha],
            cwd=str(checkout),
        )
        storage = storage_projects(run / "code", profile)
        preflight(storage)
        job = run / "build.pbs"
        job.write_text(
            pbs_script(
                run,
                state["analysis_module"],
                storage,
                profile_settings(run / "code", profile),
            )
        )
        submission_started = True
        job_id = command(
            ["/opt/pbs/default/bin/qsub", "-o", str(run / "build.log"), str(job)]
        )
        if not re.fullmatch(r"[0-9]+\.[a-zA-Z0-9_.-]+", job_id):
            raise RuntimeError(
                "Unexpected qsub response; inspect queue before retrying: " + job_id
            )
        state.update(status="queued", job_id=job_id)
        write_json(run / "state.json", state)
    except Exception as exc:
        # If qsub itself may have accepted a job, keep an explicit unresolved state.
        if submission_started:
            state.update(status="unresolved", error=str(exc))
            write_json(run / "state.json", state)
        else:
            write_json(run / "result.json", {"status": "failed", "error": str(exc)})
    return state_for(run)


def poll(root, profile="full"):
    valid_profile(profile)
    reports = []
    successes = []
    for run in (root / "runs").glob("*"):
        if not (run / "state.json").exists():
            continue
        state = refresh(run)
        if (
            state["status"] in {"validated", "published"}
            and state.get("profile", "full") == profile
        ):
            successes.append(state["created_at"])
        if state["status"] in TERMINAL and not (run / "acknowledged").exists():
            reports.append(
                {
                    k: state.get(k)
                    for k in (
                        "run_id",
                        "sha",
                        "version",
                        "status",
                        "error",
                        "job_id",
                        "profile",
                    )
                }
            )
        # Only private candidates created by this helper; never published history.
        candidate = run / "candidate"
        if (
            state["status"] in TERMINAL
            and (run / "acknowledged").exists()
            and time.time() - state["created_at"] > 30 * 86400
            and candidate.exists()
        ):
            shutil.rmtree(candidate)
    settings = json.loads((root / "settings.json").read_text())
    reference = (
        max(successes) if successes else settings.get("installed_at", time.time())
    )
    return {
        "runs": reports,
        "profile": profile,
        "last_success": max(successes) if successes else None,
        "stale": time.time() - reference > 48 * 3600,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("args", nargs="*")
    parsed = parser.parse_args()
    root = parsed.root.resolve()
    args = (
        shlex.split(os.environ["SSH_ORIGINAL_COMMAND"])
        if "SSH_ORIGINAL_COMMAND" in os.environ
        else parsed.args
    )
    if not args:
        raise ValueError("A helper command is required")
    action, values = args[0], args[1:]
    settings = json.loads((root / "settings.json").read_text())
    with (root / "controller.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if action == "submit" and len(values) in SUBMIT_ARGUMENTS:
            response = submit(root, settings, *values)
        elif action == "poll" and len(values) <= 1:
            response = poll(root, *values)
        elif action in {"log", "ack"} and len(values) == 1:
            run = root / "runs" / valid_run(values[0])
            state = state_for(run)
            if action == "ack":
                if state["status"] not in TERMINAL:
                    raise ValueError("Cannot acknowledge an unfinished build")
                (run / "acknowledged").touch()
                response = {"acknowledged": values[0]}
            else:
                print(json.dumps(state, indent=2))
                for filename in (
                    "build.log",
                    "validation.json",
                    "environment.json",
                    "inputs.json",
                ):
                    path = run / filename
                    if path.is_file():
                        print("\n" + filename)
                        with path.open("rb") as handle:
                            handle.seek(max(0, path.stat().st_size - 1024 * 1024))
                            print(handle.read().decode(errors="replace"))
                return
        else:
            raise ValueError("Command is not allowed")
    print(json.dumps(response))


if __name__ == "__main__":
    main()
