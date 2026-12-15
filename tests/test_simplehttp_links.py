"""SimpleHttp "links" mode: the files a page links to, from the last collect on"""

import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import requests

from maas_collector.rawdata.collector.simplehttpcollector import SimpleHttpCollector
from maas_collector.rawdata.collector.simplehttp.links_impl import (
    SimpleHttpLinksImplementation,
)

PAGE = """
<a href="/documents/d/sentinel/s1a_mp_user_20261101t100000_20261120t100000">old</a>
<a href="/documents/d/sentinel/s1a_mp_user_20261112t100000_20261201t100000">in</a>
<a href="https://site.test/documents/d/sentinel/s1c_mp_user_20261110t100000_20261130t100000">in</a>
<a href="/documents/d/sentinel/s1c_mp_user_20261110t100000_20261130t100000">same file</a>
<a href="/documents/d/sentinel/s1a_mp_user_20261130t100000_20261220t100000">future</a>
<a href="/documents/d/sentinel/other_file_20261112">not a plan</a>
"""


def _query(session):
    config = SimpleNamespace(
        interface_name="PLANS",
        product_url="https://site.test/plans",
        get_config_product_url=lambda: "https://site.test/plans",
        http_rest_uri="",
        link_pattern=r"/documents/d/sentinel/(?P<name>s1[a-d]_mp_user_(?P<date>\d{8})t\d{6}_\d{8}t\d{6})",
        end_date_time_offset=0,
        refresh_interval=1440,
        auth_method="",
        token_field_header="",
        token="",
    )
    journal = SimpleNamespace(
        last_date=datetime.datetime(2026, 11, 17, tzinfo=datetime.UTC),
        is_a_replay_journal=False,
    )
    end = datetime.datetime(2026, 11, 23, tzinfo=datetime.UTC)
    collector = SimpleNamespace(http_config=SimpleNamespace(timeout=10))

    return SimpleHttpLinksImplementation(collector, config, session, None, end, journal)


def test_yields_the_linked_files_from_the_last_collect():
    session = MagicMock()
    session.get.side_effect = lambda url, **_: SimpleNamespace(
        text=PAGE, content=url.encode(), raise_for_status=lambda: None
    )
    query = _query(session)

    files = list(query)

    # oldest first, one per name; before last collect - 7 days or after the end: skipped
    assert files == [
        b"https://site.test/documents/d/sentinel/s1c_mp_user_20261110t100000_20261130t100000",
        b"https://site.test/documents/d/sentinel/s1a_mp_user_20261112t100000_20261201t100000",
    ]
    assert query.get_filename(0) == "s1c_mp_user_20261110t100000_20261130t100000"


def test_a_dead_link_does_not_stop_the_newer_files():
    def get(url, **_):
        def raise_for_status():
            if url.endswith("s1c_mp_user_20261110t100000_20261130t100000"):
                raise requests.HTTPError("404 Client Error")

        return SimpleNamespace(
            text=PAGE, content=url.encode(), raise_for_status=raise_for_status
        )

    session = MagicMock()
    session.get.side_effect = get
    query = _query(session)

    files = list(query)

    # the oldest file is dead: the newer one is still collected, under its own name
    assert files == [
        b"https://site.test/documents/d/sentinel/s1a_mp_user_20261112t100000_20261201t100000",
    ]
    assert query.get_filename(0) == "s1a_mp_user_20261112t100000_20261201t100000"


def test_report_name_is_the_linked_file_in_links_mode_only():
    collector = object.__new__(SimpleHttpCollector)
    config = SimpleNamespace(protocol_version="links", get_config_product_url=lambda: "https://site.test/plans")

    assert collector.report_name(config, "s1a_mp_user_20261112t100000_20261201t100000") == (
        "s1a_mp_user_20261112t100000_20261201t100000"
    )
    config.protocol_version = "v1"
    assert collector.report_name(config, "page_0") == "https://site.test/plans"


def test_a_plan_file_is_extracted_with_its_name_and_the_config_force_update(tmp_path):
    # force_update: a datatake a newer plan repeats unchanged still gets the newer reportName
    collector = object.__new__(SimpleHttpCollector)
    collector.args = SimpleNamespace(working_directory=str(tmp_path))
    collector.http_config = SimpleNamespace(keep_files=False)
    collector.logger = MagicMock()
    collector.extract_from_file = MagicMock()
    config = SimpleNamespace(
        protocol_version="links", force_update=True, get_config_product_url=lambda: "https://site.test/plans"
    )

    collector.save_in_file_and_extract(b"<kml/>", "s1a_mp_user_20261112t100000_20261201t100000", config, None, None)

    kwargs = collector.extract_from_file.call_args.kwargs
    assert kwargs["report_name"] == "s1a_mp_user_20261112t100000_20261201t100000"
    assert kwargs["force_update"] is True
