"""The exact missing CEMS files observed in the unpublished 2026-12-07 trial.

This is a finite allowlist, not permission to omit the rt52 project or arbitrary
missing ERA5 files. See docs/management/nightly.rst for evidence and retirement.
"""

import calendar
import hashlib
from functools import lru_cache
from pathlib import Path

SOURCE = "era5_rt52"
ROOT = "/g/data/rt52/era5-derived/cems/"
MANIFEST_SHA256 = "0a74dda3b6f2bf4e62b347e32f328069bc861b38cec9cf03dc95733fe3feb108"
VARIABLES = (
    "bi",
    "bui",
    "danger_risk",
    "dc",
    "dmc",
    "dsr",
    "erc",
    "fdi",
    "ffmc",
    "fwi",
    "ic",
    "isi",
    "kbdi",
    "sc",
)
# Complete months from January 1979 through January 2021 / July 2022.
MONTHS = {"v3-1": 505, "v4-0": 523}


@lru_cache(maxsize=1)
def known_paths():
    """Reconstruct the reviewed 14,392-path manifest without a large data file."""
    paths = set()
    for version, months in MONTHS.items():
        for offset in range(months):
            year, month = 1979 + offset // 12, 1 + offset % 12
            first = f"{year:04}{month:02}01"
            last = f"{year:04}{month:02}{calendar.monthrange(year, month)[1]:02}"
            for variable in VARIABLES:
                paths.add(
                    f"{ROOT}{version}/oper/{variable}/"
                    f"{variable}_era5_cems_{version}_oper_{first}-{last}.nc"
                )
    digest = hashlib.sha256(("\n".join(sorted(paths)) + "\n").encode()).hexdigest()
    if digest != MANIFEST_SHA256:
        raise RuntimeError(
            "The CEMS allowlist differs from the reviewed trial manifest"
        )
    return frozenset(paths)


def missing_paths(paths, *, reject_unknown=True):
    """Return approved, currently absent paths; never hide permission/I/O errors."""
    approved = known_paths()
    missing = set()
    for value in sorted(set(paths)):
        if not value.startswith(ROOT):
            continue
        if not reject_unknown and value not in approved:
            continue
        try:
            Path(value).stat()
        except FileNotFoundError:
            if value not in approved:
                raise RuntimeError(f"Unapproved missing CEMS asset: {value}")
            missing.add(value)
    return missing
