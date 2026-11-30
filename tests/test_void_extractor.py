"""Tests for VoidExtractor: an entry that only backs its files up"""

import json
from unittest.mock import Mock, patch

import pytest
from opensearchpy.connection.connections import connections as es_connections

from backup_samples import LOCAL, backups_file, entry
from maas_collector.rawdata.collector.filecollector import CollectorArgs, FileCollector
from maas_collector.rawdata.configuration import build_extractor
from maas_collector.rawdata.extractor import VoidExtractor
from maas_collector.rawdata.extractor.static import check_extractor_static

# not UTF-8: LogExtractor, XMLExtractor and the others fail on it
BINARY = b"\x1f\x8b\x08\x00\xff\xfe\x00binary\x80\x81"

VOID = {"class": "VoidExtractor"}


@pytest.fixture(name="default_connection")
def fixture_default_connection():
    client = Mock()
    es_connections.add_connection("default", client)
    yield client
    es_connections._conn = {}
    es_connections._kwargs = {}


def test_it_extracts_nothing_and_never_opens_the_file(tmp_path):
    assert list(VoidExtractor().extract(str(tmp_path / "does-not-exist"))) == []


def test_it_is_built_from_a_class_without_args():
    assert isinstance(build_extractor(VOID), VoidExtractor)


def test_the_static_check_accepts_it_and_refuses_unknown_args():
    check_extractor_static(VOID)

    with pytest.raises(ValueError):
        check_extractor_static(VOID | {"args": {"pattern": ".*"}})


def load(tmp_path, extractor) -> FileCollector:
    """a collector whose single entry backs its files up to a local directory"""
    (tmp_path / "backup").mkdir()
    collector_entry = entry(backup="archive-a")
    if extractor is None:
        del collector_entry["extractor"]
    else:
        collector_entry["extractor"] = extractor

    files = {
        "backups/archive-a.json": backups_file(
            LOCAL | {"directory": str(tmp_path / "backup")}
        ),
        "entries.json": {"collectors": [collector_entry]},
    }
    for name, content in files.items():
        target = tmp_path / "conf" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(content), encoding="UTF-8")

    collector = FileCollector(CollectorArgs(rawdata_config_dir=str(tmp_path / "conf")))
    collector.load_config()
    return collector


def ingest(collector, path):
    """extract_from_file with a parallel_bulk that consumes the documents, so the
    extractor really runs; returns the documents it was given"""
    documents = []

    def consume(_client, actions, **_kwargs):
        documents.extend(actions)
        return iter(())

    with patch(
        "maas_collector.rawdata.collector.filecollector.parallel_bulk",
        side_effect=consume,
    ):
        collector.extract_from_file(
            str(path), collector.configs[0], report_name=path.name
        )

    return documents


def test_a_binary_file_is_backed_up_and_publishes_nothing(default_connection, tmp_path):
    collector = load(tmp_path, VOID)
    product = tmp_path / "S2C_OPER_REP__MACP__0025.DBL"
    product.write_bytes(BINARY)

    assert ingest(collector, product) == []
    assert (tmp_path / "backup" / "ITF_A" / product.name).read_bytes() == BINARY


def test_without_extractor_the_file_is_backed_up_but_the_extraction_fails(
    default_connection, tmp_path
):
    """why VoidExtractor exists: an entry may omit `extractor`, but the run fails"""
    collector = load(tmp_path, None)
    product = tmp_path / "S2C_OPER_REP__MACP__0025.DBL"
    product.write_bytes(BINARY)

    with pytest.raises(AttributeError):
        ingest(collector, product)

    assert (tmp_path / "backup" / "ITF_A" / product.name).read_bytes() == BINARY
