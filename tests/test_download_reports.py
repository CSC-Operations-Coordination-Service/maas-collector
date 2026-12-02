"""Tests for the backup reports of downloaded products: the product stamped on the
reports of its files, and the KO report of a download that failed"""

import io
import json
import os
import tarfile
from unittest.mock import Mock, patch

import pytest
import requests
from opensearchpy.connection.connections import connections as es_connections

from maas_collector.rawdata.collector.filecollector import CollectorArgs, DownloadError
from maas_collector.rawdata.collector.odatacollector import (
    ODataCollector,
    ODataConfiguration,
)

CONF_DIR = os.path.join(os.path.dirname(__file__), "conf")

PRODUCT = {
    "Id": "0b1a5eb6-6b34-49e6-8407-1504c5a6875a",
    "Name": "S2C_REP__MACP_0025.TGZ",
}

MEMBERS = {"S2C_REP__MACP_0025/a.xml": b"<a/>", "S2C_REP__MACP_0025/b.bin": b"\x80\x81"}

LOCAL = {"name": "on-demand", "type": "BackupLocal", "report_model": "Backup"}

S3 = {
    "name": "on-demand",
    "type": "BackupS3",
    "directory": "on-demand",
    "buckets": ["bucket-a", "bucket-b"],
    "s3_endpoint_url": "https://storage.example",
    "s3_region": "region-1",
    "s3_signature_version": "s3v4",
    "report_model": "Backup",
    # never read here: the keys are not loaded, the KO report needs none
    "credentials": "backup-on-demand",
}


@pytest.fixture(name="default_connection")
def fixture_default_connection():
    client = Mock()
    es_connections.add_connection("default", client)
    yield client
    es_connections._conn = {}
    es_connections._kwargs = {}


@pytest.fixture(name="boto3")
def fixture_boto3():
    """no real S3 client: building one takes seconds, and nothing may be sent"""
    with patch("maas_collector.backup.s3_backup.boto3") as boto3:
        yield boto3


@pytest.fixture(name="reports")
def fixture_reports(default_connection, boto3):  # pylint: disable=unused-argument
    """the documents of every report bulk, and a parallel_bulk that consumes the
    data documents so that the extractor really runs"""
    documents = []

    def store(_client, actions, **_kwargs):
        documents.extend(action["_source"] for action in actions)
        return len(actions), []

    def consume(_client, actions, **_kwargs):
        list(actions)
        return iter(())

    with patch("maas_collector.rawdata.backup_report.bulk", side_effect=store), patch(
        "maas_collector.rawdata.collector.filecollector.parallel_bulk",
        side_effect=consume,
    ), patch("maas_collector.rawdata.collector.odatacollector.build_authentication"):
        yield documents


def load(tmp_path, backup: dict, file_pattern: str = "*.*") -> ODataCollector:
    """a parent entry that downloads the MACP products and a child entry that only
    backs up the members of their archive"""
    conf = tmp_path / "conf"
    conf.mkdir()

    with open(
        os.path.join(CONF_DIR, "backup_report", "models.json"), encoding="UTF-8"
    ) as models:
        backup_model = json.load(models)["models"][0]

    (conf / "odata.json").write_text(
        json.dumps(
            {
                "models": [
                    backup_model,
                    {"name": "ParentProduct", "index": "", "fields": []},
                    {"name": "SupportFile", "index": "", "fields": []},
                ],
                "backups": [backup],
                "collectors": [
                    {
                        "interface_name": "PARENT",
                        "file_pattern": "PARENT_*.json",
                        "id_field": "",
                        "routing_key": "",
                        "model": "ParentProduct",
                        "odata_product_url": "https://catalogue.example",
                        "download_file_pattern": ["*REP__MACP_*"],
                        "extractor": {"class": "VoidExtractor"},
                    },
                    {
                        "interface_name": "AUXIP",
                        "parent_file_pattern": "*REP__MACP_*.TGZ",
                        "file_pattern": file_pattern,
                        "id_field": "",
                        "routing_key": "",
                        "no_credential": True,
                        "model": "SupportFile",
                        "backup": "on-demand",
                        "extractor": {"class": "VoidExtractor"},
                    },
                ],
            }
        ),
        encoding="UTF-8",
    )

    work = tmp_path / "work"
    work.mkdir()

    collector = ODataCollector(
        CollectorArgs(rawdata_config_dir=str(conf), working_directory=str(work)),
        ODataConfiguration(),
    )
    collector.load_config()
    collector._messenger = Mock()
    return collector


def archive(directory: str = "") -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        if directory:
            info = tarfile.TarInfo(directory)
            info.type = tarfile.DIRTYPE
            tar.addfile(info)
        for name, content in MEMBERS.items():
            info = tarfile.TarInfo(name)
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
    return buffer.getvalue()


def collect(collector, response=None, error=None):
    """one listed page with PRODUCT, downloaded through a mocked session"""
    session = Mock()
    session.get.return_value = response
    session.get.side_effect = error
    parent = collector.configs[0]
    collector.post_process_data({"value": [PRODUCT]}, "PARENT_0.json", parent, session)


def test_the_members_of_an_archive_are_reported_with_its_product(reports, tmp_path):
    (tmp_path / "backup").mkdir()
    collector = load(tmp_path, LOCAL | {"directory": str(tmp_path / "backup")})

    collect(collector, Mock(status_code=200, content=archive()))

    assert sorted(report["source_filename"] for report in reports) == ["a.xml", "b.bin"]
    for report in reports:
        assert report["status"] == "OK"
        assert report["product_id"] == PRODUCT["Id"]
        assert report["product_name"] == PRODUCT["Name"]
        assert report["backup_name"] == "on-demand"
        assert report["interface_name"] == "AUXIP"

    for name, content in MEMBERS.items():
        backed_up = tmp_path / "backup" / "AUXIP" / os.path.basename(name)
        assert backed_up.read_bytes() == content


def test_a_failed_download_is_one_ko_report_per_destination(reports, boto3, tmp_path):
    collector = load(tmp_path, S3)

    with pytest.raises(DownloadError, match="HTTP 503"):
        collect(collector, Mock(status_code=503, content=b"Service Unavailable"))

    # nothing is sent: the report needs no credential and no transfer
    boto3.client.return_value.upload_file.assert_not_called()

    assert sorted(report["destination"] for report in reports) == [
        "bucket-a",
        "bucket-b",
    ]
    for report in reports:
        assert report["status"] == "KO"
        assert report["error_type"] == "DownloadError"
        assert "HTTP 503: Service Unavailable" in report["details"]
        assert report["destination_path"] == ""
        assert report["filename"] == PRODUCT["Name"]
        assert report["product_id"] == PRODUCT["Id"]
        assert report["product_name"] == PRODUCT["Name"]
        assert report["backup_name"] == "on-demand"
        assert report["interface_name"] == "AUXIP"
        assert report["model_name"] == "SupportFile"
        assert report["origin"] == "collector"


def test_the_download_error_is_still_a_value_error(reports, tmp_path):
    """what the odata collector raised before, which callers may catch"""
    collector = load(tmp_path, S3)

    with pytest.raises(ValueError):
        collect(collector, Mock(status_code=404, content=b""))


def test_a_network_error_is_reported_with_its_class(reports, tmp_path):
    collector = load(tmp_path, S3)

    with pytest.raises(requests.ConnectionError):
        collect(collector, error=requests.ConnectionError("proxy refused"))

    assert {report["error_type"] for report in reports} == {"ConnectionError"}
    assert all("proxy refused" in report["details"] for report in reports)


def test_without_report_model_a_failed_download_writes_nothing(reports, tmp_path):
    collector = load(tmp_path, {k: v for k, v in S3.items() if k != "report_model"})

    with pytest.raises(DownloadError):
        collect(collector, Mock(status_code=503, content=b""))

    assert reports == []


def test_a_report_that_cannot_be_stored_does_not_hide_the_download_error(
    reports, tmp_path
):
    collector = load(tmp_path, S3)

    with patch(
        "maas_collector.rawdata.backup_report.bulk", side_effect=OSError("down")
    ):
        with pytest.raises(DownloadError):
            collect(collector, Mock(status_code=503, content=b""))


def test_a_broad_pattern_backs_up_the_files_and_skips_the_directory(reports, tmp_path):
    """a MACP archive with a directory entry, and an entry that takes every member"""
    (tmp_path / "backup").mkdir()
    collector = load(tmp_path, LOCAL | {"directory": str(tmp_path / "backup")}, "*")

    collect(collector, Mock(status_code=200, content=archive("S2C_REP__MACP_0025")))

    assert sorted(report["source_filename"] for report in reports) == ["a.xml", "b.bin"]
    assert {report["status"] for report in reports} == {"OK"}
