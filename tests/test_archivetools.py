"""Tests for the archive helpers of the odata collector: only regular files are
extracted, whatever the pattern"""

import io
import logging
import tarfile
import zipfile

from maas_collector.rawdata.collector.tools.archivetools import (
    extract_files_in_tar,
    extract_files_in_zip,
)

LOGGER = logging.getLogger(__name__)


def make_tgz(path):
    with tarfile.open(path, "w:gz") as tar:
        directory = tarfile.TarInfo("PRODUCT_0025")
        directory.type = tarfile.DIRTYPE
        tar.addfile(directory)

        for name in ("PRODUCT_0025/a.xml", "PRODUCT_0025/NOEXT"):
            info = tarfile.TarInfo(name)
            info.size = 3
            tar.addfile(info, io.BytesIO(b"abc"))

        link = tarfile.TarInfo("PRODUCT_0025/link.xml")
        link.type = tarfile.SYMTYPE
        link.linkname = "a.xml"
        tar.addfile(link)


def test_a_broad_pattern_extracts_the_files_of_a_tar_only(tmp_path):
    archive = tmp_path / "PRODUCT_0025.TGZ"
    make_tgz(archive)
    out = tmp_path / "out"

    extracted = extract_files_in_tar(LOGGER, str(archive), str(out), "*")

    assert sorted(extracted) == [
        str(out / "PRODUCT_0025" / "NOEXT"),
        str(out / "PRODUCT_0025" / "a.xml"),
    ]
    assert all((out / name).is_file() for name in ("PRODUCT_0025/a.xml",))


def test_the_pattern_still_selects_the_files_of_a_tar(tmp_path):
    archive = tmp_path / "PRODUCT_0025.TGZ"
    make_tgz(archive)

    extracted = extract_files_in_tar(
        LOGGER, str(archive), str(tmp_path / "out"), "*.xml"
    )

    assert extracted == [str(tmp_path / "out" / "PRODUCT_0025" / "a.xml")]


def test_a_broad_pattern_extracts_the_files_of_a_zip_only(tmp_path):
    archive = tmp_path / "PRODUCT_0025.zip"
    with zipfile.ZipFile(archive, "w") as zip_fd:
        zip_fd.writestr("PRODUCT_0025/", "")
        zip_fd.writestr("PRODUCT_0025/a.xml", "abc")
    out = tmp_path / "out"

    extracted = extract_files_in_zip(LOGGER, str(archive), str(out), "*")

    assert extracted == [str(out / "PRODUCT_0025" / "a.xml")]
