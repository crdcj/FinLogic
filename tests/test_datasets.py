import os
import time
from io import BytesIO
from urllib.error import URLError

import polars as pl
import pytest

from finlogic import _datasets


@pytest.fixture
def cache(monkeypatch, tmp_path):
    monkeypatch.setenv("FINLOGIC_CACHE_DIR", str(tmp_path))
    return tmp_path / "companies.parquet"


@pytest.fixture
def downloads(monkeypatch):
    """Replace the network, and return the URLs requested."""
    urls: list[str] = []

    def fake_urlopen(url, timeout):
        urls.append(url)
        file = BytesIO()
        pl.DataFrame({"version": [len(urls)]}).write_parquet(file)
        file.seek(0)
        return file

    monkeypatch.setattr(_datasets, "urlopen", fake_urlopen)
    return urls


def version() -> int:
    return _datasets.scan("companies").collect().item()


def make_old(path):
    yesterday = time.time() - _datasets.MAX_AGE_SECONDS - 1
    os.utime(path, (yesterday, yesterday))


def test_data_is_downloaded_once(cache, downloads):
    assert version() == version() == 1
    assert downloads == [f"{_datasets.DATA_URL}/companies.parquet"]


def test_old_data_is_updated(cache, downloads):
    version()
    make_old(cache)
    assert version() == len(downloads) == 2


def test_old_data_is_used_if_the_update_fails(cache, downloads, monkeypatch):
    version()
    make_old(cache)

    def fail(url, timeout):
        raise URLError("offline")

    monkeypatch.setattr(_datasets, "urlopen", fail)
    with pytest.warns(UserWarning, match="offline"):
        assert version() == 1

    cache.unlink()
    with pytest.raises(URLError):
        version()


def test_refresh_downloads_everything_again(cache, downloads):
    version()
    _datasets.refresh()
    assert version() > 1
    assert sorted(p.name for p in cache.parent.iterdir()) == [
        "accounts.parquet",
        "companies.parquet",
    ]
