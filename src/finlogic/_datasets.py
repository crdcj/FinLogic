"""Download, cache and scan the datasets published in finlogic-data."""

import os
import shutil
import sys
import time
import warnings
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.request import urlopen

import polars as pl

DATA_URL = "https://github.com/crdcj/finlogic-data/releases/latest/download"
MAX_AGE_SECONDS = 24 * 60 * 60
TIMEOUT_SECONDS = 60


def cache_dir() -> Path:
    """Folder of the downloaded files. Set FINLOGIC_CACHE_DIR to change it."""
    if custom := os.environ.get("FINLOGIC_CACHE_DIR"):
        return Path(custom)
    if sys.platform == "win32":
        base = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local"))
    elif sys.platform == "darwin":
        base = Path.home() / "Library/Caches"
    else:
        base = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache"))
    return base / "finlogic"


def scan(name: str) -> pl.LazyFrame:
    """Scan a dataset, downloading it if there isn't a recent copy."""
    path = cache_dir() / f"{name}.parquet"
    is_recent = path.exists() and time.time() - path.stat().st_mtime < MAX_AGE_SECONDS
    if not is_recent:
        try:
            _download(name, path)
        except OSError as error:
            if not path.exists():
                raise
            warnings.warn(
                f"Using the data downloaded before, as the update failed: {error}",
                stacklevel=2,
            )
    return pl.scan_parquet(path)


def refresh() -> None:
    """Download the latest data now.

    This is optional: FinLogic downloads the data when it's first needed and
    updates it once a day.
    """
    for name in ("accounts", "companies"):
        _download(name, cache_dir() / f"{name}.parquet")


def _download(name: str, path: Path) -> None:
    # Polars can't read the URL directly, since GitHub rejects suffix ranges
    path.parent.mkdir(parents=True, exist_ok=True)
    with (
        urlopen(f"{DATA_URL}/{name}.parquet", timeout=TIMEOUT_SECONDS) as response,
        NamedTemporaryFile(dir=path.parent, delete=False) as file,
    ):
        shutil.copyfileobj(response, file)
    # Other processes never see a partial file
    os.replace(file.name, path)
