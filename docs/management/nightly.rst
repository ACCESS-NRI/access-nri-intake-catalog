Nightly catalog builds
======================

The ``Nightly Gadi catalog`` workflow submits a PBS job at 00:17
Australia/Brisbane and checks outstanding jobs twice an hour. GitHub schedules
can be delayed; this is a requested submission time, not a publication deadline.
The workflow runs only from ``main`` and requires repository variable
``GADI_NIGHTLY_ENABLED=true``. Manual dispatch can submit or only check status.

The NCI submitter must belong to every project in ``bin/build_all.sh`` and have
read access to every source and metadata file. ``iq82`` supplies compute;
``xp65`` stores the catalog. The initial deployment uses ``rb5533``. Keep
``jk72`` in the required inputs: missing membership must block the build rather
than silently omit the Shackleton dataset.

Installation
------------

Install a reviewed copy of ``bin/nightly/control.py`` in an owner-controlled
directory, for example ``/g/data/xp65/admin/catalog-nightly/rb5533`` (mode 700).
Create ``settings.json`` there::

    {
      "analysis_module": "conda/analysis3-26.11",
      "trusted_ref": "main",
      "publish": false,
      "installed_at": 1796515200
    }

Use the actual installation Unix timestamp. Test the chosen module from a
clean PBS environment before enabling submissions. The worker calls the pinned
analysis environment's own Python launcher directly, so it does not depend on
the login shell successfully loading its module. It uses the exact
checked-out source via ``PYTHONPATH`` and records all installed package versions.
The existing admin virtual environment and ``analysis3-latest`` are not used.

Create a dedicated SSH key. Its authorized_keys entry must restrict it to the
installed helper, with no forwarding or interactive shell::

    restrict,command="/usr/bin/python3 /g/data/xp65/admin/catalog-nightly/rb5533/control.py --root /g/data/xp65/admin/catalog-nightly/rb5533" ssh-ed25519 ... catalog-nightly

The helper accepts only ``submit SHA RUN_ID-ATTEMPT YYYY-MM-DD``, ``poll``,
``log RUN_ID-ATTEMPT`` and ``ack RUN_ID-ATTEMPT``. Submission fetches the trusted
branch and rejects any other commit. SSH input cannot enable publication,
choose another repository, execute a shell command, or read arbitrary files.
Only the account owner should edit the installed helper or settings.

Create GitHub environment ``catalog-nightly``, allowing deployments only from
``main`` (no required reviewer for unattended nights). Add environment secrets
``GADI_CATALOG_BUILD_KEY`` and ``GADI_CATALOG_KNOWN_HOSTS``. Verify host keys
independently; do not trust an unverified ssh-keyscan result. Set repository
variable ``GADI_NIGHTLY_USER`` to the NCI username. The existing ``DEPLOY_KEY``,
``GADI_KNOWN_HOSTS`` and ``NECTAR_CLOUDS_YAML`` remain mirroring credentials.

Build and publication
---------------------

Every build has an immutable Git worktree, copied configs and metadata with
hashes, the previous catalog descriptor, environment inventory, logs, and a
durable result. The manual script's config list and storage request remain the
authoritative input list. Source catalog data itself is live and can change
during a build; metadata hashes are provenance, not a snapshot of all raw data.
Builder workers and Polars threads are capped at the PBS CPU allocation;
BLAS/OpenMP use one thread per worker to avoid nested oversubscription.

Builds use ``--strict --no_concretize`` in a private candidate directory. Strict
mode rejects invalid experiment metadata and failed sources. Validation checks
expected source names, removed sources, empty tables, datastore row decreases
greater than 1%, newly invalid assets, and one representative asset per source.
NetCDF/Zarr samples are opened for metadata; this does not read all data values
or prove every indexed file is readable. Unknown formats fail closed.

With ``publish=false``, success means **validated, unpublished**. After several
successful nights and review of the comparisons, the owner can set
``publish=true``. Future jobs then rebase the candidate paths and promote with
``catalog-concretize``. Existing versions are never overwritten. A changed
public descriptor during the build blocks promotion. Do not run the legacy
``build_all.sh`` directly during promotion: it does not participate in this
helper's lock. Use the nightly workflow for manual automated submissions too.

The previous descriptor is retained as ``runs/RUN_ID/previous-catalog.yaml``.
To roll back, verify the old version still exists and atomically replace the
public ``catalog.yaml`` with that saved descriptor. A maintainer should perform
rollback explicitly; the automation never deletes published versions.

Only a verified published result triggers Nectar mirroring, using ``xp65_ci``.
Reporting/mirroring failures remain unacknowledged and are retried by the next
poll. A failed build is acknowledged after its logs and failed commit status
are recorded. Re-running a submission with the same run ID reuses the existing
job; a new attempt cannot overlap an active job. PBS disappearance or a zero
PBS exit without a worker result is a failure, not a successful build.

Operations and retention
------------------------

Inspect Actions artifacts and ``catalog/nightly`` commit status. Enable GitHub
Actions failure notifications for the responsible maintainers. A status check
fails when no candidate has validated in 48 hours. If GitHub disables all
schedules after repository inactivity, that check cannot run either: an
independent external freshness monitor is needed for an absolute liveness
guarantee. This deployment does not create an external notification service.

PBS jobs older than 18 hours, status-service outages, and interrupted
submissions block further submissions until their state is known. Inspect the
recorded job ID and queue before any manual cancellation or state repair.
Disabling the GitHub workflow does not cancel an already submitted PBS job.

Acknowledged private candidates are removed after 30 days. Public versions,
input snapshots, logs, and provenance records are retained. GitHub log artifacts
expire after 30 days. Budget disk usage before enabling daily publication
(the November 2026 catalog is approximately 1.55 GB per version).

Validation before enabling
--------------------------

Run ``pytest tests/test_nightly.py tests/test_cli.py`` and the repository checks.
Verify a wrong commit and forbidden SSH command are rejected, a missing project
stops before qsub, and a PBS environment smoke test succeeds. Then run a complete
unpublished catalog build. Inspect the comparisons and only enable publication
after several successful scheduled builds. Preserve the existing default
catalog throughout this rollout.
