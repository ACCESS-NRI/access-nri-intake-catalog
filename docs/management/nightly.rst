Nightly catalog builds
======================

The ``Nightly Gadi catalog`` workflow submits a PBS job at 00:17
Australia/Brisbane and checks outstanding jobs twice an hour. GitHub schedules
can be delayed; this is a requested submission time, not a publication deadline.
The workflow runs only from ``main`` and requires repository variable
``GADI_NIGHTLY_ENABLED=true``. Manual dispatch can submit or only check status.
The polling schedule runs at minutes 13 and 43 UTC each hour.

For a full build, the NCI submitter must belong to every project in
``bin/build_all.sh`` and have read access to every source and metadata file. ``iq82`` supplies compute;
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

The helper accepts only ``submit SHA RUN_ID-ATTEMPT YYYY-MM-DD [PROFILE]``, ``poll [PROFILE]``,
``log RUN_ID-ATTEMPT`` and ``ack RUN_ID-ATTEMPT``. Submission fetches the trusted
branch and rejects any other commit. SSH input cannot enable publication,
choose another repository, execute a shell command, or read arbitrary files.
Only the account owner should edit the installed helper or settings.
The optional profile is ``full`` (the default), ``shackleton`` or ``cmip7``.
Install the updated helper before dispatching the updated workflow. Profile
definitions are read from the verified commit, so no separate profile file
needs to be installed alongside the helper.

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

Build profiles
~~~~~~~~~~~~~~

``bin/nightly/profiles.json`` defines the inputs, storage and PBS resources
for named builds. The controller and worker read the same file from the exact
trusted commit. Its checksum is included in ``inputs.json`` and the build
report. The ``full`` profile takes its config list and storage request from
``bin/build_all.sh``; its null config/storage fields mean inherit that list.

.. list-table:: Available profiles
   :header-rows: 1

   * - Profile
     - Inputs
     - Storage
     - PBS request
   * - ``full``
     - All configs in ``bin/build_all.sh``
     - All projects in ``bin/build_all.sh``
     - 48 CPUs, 192 GB, 6 hours
   * - ``shackleton``
     - ``romsiceshelf.yaml``
     - ``xp65``, ``jk72``
     - 2 CPUs, 8 GB, 20 minutes
   * - ``cmip7``
     - ``cmip7.yaml``
     - ``xp65``, ``ib12``, ``im55``
     - 4 CPUs, 16 GB, 30 minutes

All profiles use ``iq82`` compute. Queue delay is separate from build time.
Shackleton contains the single ``shackleton_v4_jk72`` source (26 datastore
rows in the December 2026 trial). CMIP7 imports NCI's existing catalogs from
``ib12`` and ``im55`` into the ``cmip7_replicated`` and ``cmip7_australian``
datastores. It refreshes our copies; generating NCI's upstream catalogs remains
outside this workflow.

Select a profile in the manual Run workflow form, or set repository variable
``GADI_NIGHTLY_PROFILE=cmip7`` for CMIP7-only nightly submissions. An unset
variable defaults to ``full``; manual dispatch uses its explicit choice.
``GADI_NIGHTLY_ENABLED=true`` gates all submissions and polling, including
manual runs. The nightly submission and polling crons are unchanged. Keep the
Gadi setting ``publish=false`` throughout testing.

Every subset rebuilds without datastore reuse and exercises the same SSH,
PBS, snapshot, strict-build, validation and reporting path. Both the controller
and worker force publication off for every profile other than ``full``, even
if the owner's setting is ``publish=true``. A profile definition cannot enable
subset publication. Outputs remain in private run directories. Validation
compares selected sources with the previous public catalog and retains source
completeness, row-count, invalid-asset and representative-read checks. Full
builds retain all existing whole-catalog checks.

Statuses are ``catalog/nightly`` for full builds and
``catalog/subset/shackleton`` or ``catalog/subset/cmip7`` for subsets. Polling
reports all completed jobs but checks freshness only for the selected profile.
A successful CMIP7 build cannot reset the full or Shackleton freshness clocks.
The 48-hour failure check applies to whichever profile is selected. Before a
profile has any successful build, the installation timestamp remains the
freshness reference; an initial dispatch may therefore alert while its first
PBS job is still queued. Freshness measures successful builds, not upstream
data arrival. Choose ``full`` again to resume full-catalog freshness checks.

To add another subset, add its config filenames, storage and resource request
to ``profiles.json``, then add its name to the workflow's profile choices and
validation case. No profile-specific worker or controller logic is required.
Keep full-catalog publication separate: publishing selective updates would
require assembling and validating a complete catalog first.

A manual subset build tests execution, not GitHub cron delivery. Confirm an
Actions run with ``event=schedule`` and the nightly submission cron receipt to
verify the schedule itself.

Temporary CEMS exclusion
~~~~~~~~~~~~~~~~~~~~~~~~

The unpublished `7 December 2026 trial report
<https://github.com/ACCESS-NRI/access-nri-intake-catalog/actions/runs/47732988504>`_
identified 14,392 entries in ``era5_rt52`` pointing into the empty
``/g/data/rt52/era5-derived/cems`` tree. The same entries occur in the previous
public catalog. The nightly worker excludes only these exact, currently absent
files. The rest of ERA5, the rt52 project, and all other sources remain required.

``nightly_cems.py`` reconstructs the finite manifest: 14 variables (``bi``,
``bui``, ``danger_risk``, ``dc``, ``dmc``, ``dsr``, ``erc``, ``fdi``, ``ffmc``,
``fwi``, ``ic``, ``isi``, ``kbdi``, ``sc``), with monthly ``oper`` files from
January 1979 through January 2021 for ``v3-1`` and through July 2022 for
``v4-0``. The SHA-256 of sorted paths, each followed by a newline, is
``0a74dda3b6f2bf4e62b347e32f328069bc861b38cec9cf03dc95733fe3feb108``.

Every listed CEMS path is checked on each build. Restored files are retained;
missing CEMS paths outside this manifest and permission or I/O errors fail the
build. The worker refreshes ERA5's searchable metadata after filtering and
records the excluded paths in ``cems-exclusions.json`` inside the candidate.
The validation report includes the exclusion count and manifest checksum.

For the row-count comparison, only approved, currently absent rows actually
present in the previous ERA5 datastore are subtracted from its baseline. The
1% decrease guard continues to apply to the remaining rows, and all other
validation checks remain active. Once upstream repairs the files or removes
the stale entries, review a fresh build and retire this temporary policy.
Publication does not become enabled by applying the exclusion.

Build and publication controls
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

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
fails when no candidate for the selected profile has validated in 48 hours. If GitHub disables all
schedules after repository inactivity, that check cannot run either: an
independent external freshness monitor is needed for an absolute liveness
guarantee. This deployment does not create an external notification service.

The workflow file is ``.github/workflows/catalog-nightly.yml``. Its
``Record workflow trigger`` job records the event type, cron expression, actor,
commit and build-enable flag even when catalog jobs are disabled. It uses no
Gadi credentials. Inspect this receipt to distinguish trigger delivery from a
skipped, queued or failed catalog job.

Verify actual schedule delivery in Actions with the ``event:schedule`` filter;
a successful manual dispatch alone does not verify cron. If an active workflow
has no scheduled events, check the default branch and associated actor. GitHub
documents `changing the cron schedule
<https://docs.github.com/en/actions/how-tos/troubleshoot-workflows#scheduled-workflow-stopped-running>`_
as a recovery step for an inactive actor.

On 8 December 2026, repository-wide API history still contained no scheduled
runs, although manual dispatch worked, Actions was enabled, and the cron author
was active. An earlier disable/re-enable and polling-cron edit had not restored
delivery. The workflow was moved from ``nightly_catalog.yml`` to this new path,
and the polling minutes changed, to request a fresh schedule registration.
This is a recovery attempt, not proof of the underlying GitHub scheduler cause.
Confirm an actual scheduled run after merging before declaring recovery. The
nightly submission time remains 00:17 Australia/Brisbane. Publication is still
controlled separately by the owner-managed Gadi setting.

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

Run ``pytest tests/test_nightly.py tests/test_nightly_cems.py tests/test_cli.py``
and the repository checks.
Verify a wrong commit and forbidden SSH command are rejected, a missing project
stops before qsub, and a PBS environment smoke test succeeds. Then run a complete
unpublished catalog build. Inspect the comparisons and only enable publication
after several successful scheduled builds. Preserve the existing default
catalog throughout this rollout.
