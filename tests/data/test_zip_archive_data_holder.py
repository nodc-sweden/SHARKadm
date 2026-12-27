from unittest.mock import Mock
from zipfile import ZipFile

import pytest
from nodc_config import Config

from sharkadm import adm_logger, utils
from sharkadm.data.zip_archive import PolarsZipArchiveDataHolder


@pytest.fixture
def archive_path(tmp_path, monkeypatch):
    monkeypatch.setattr(utils, "TEMP_DIRECTORY", tmp_path / "temp")
    monkeypatch.setattr(adm_logger, "log_workflow", Mock())
    path = tmp_path / "SHARK_unknown.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr("first.txt", "first")
    return path


def test_reloading_archive_does_not_mix_files(archive_path):
    first = PolarsZipArchiveDataHolder(archive_path, nodc_conf=Mock(Config))
    with ZipFile(archive_path, "w") as archive:
        archive.writestr("second.txt", "second")
    second = PolarsZipArchiveDataHolder(archive_path, nodc_conf=Mock(Config))

    assert [path.name for path in second.list_files()] == ["second.txt"]
    assert [path.name for path in first.list_files()] == ["first.txt"]


def test_explicit_cache_can_be_populated_and_reused(archive_path):
    first = PolarsZipArchiveDataHolder(
        archive_path, nodc_conf=Mock(Config), load_from_temp_folder=True
    )
    with ZipFile(archive_path, "w") as archive:
        archive.writestr("new.txt", "new")
    fresh = PolarsZipArchiveDataHolder(archive_path, nodc_conf=Mock(Config))
    assert [path.name for path in fresh.list_files()] == ["new.txt"]

    archive_path.unlink()
    cached = PolarsZipArchiveDataHolder(
        archive_path, nodc_conf=Mock(Config), load_from_temp_folder=True
    )

    assert cached.unzipped_archive_directory == first.unzipped_archive_directory
    assert [path.name for path in cached.list_files()] == ["first.txt"]
