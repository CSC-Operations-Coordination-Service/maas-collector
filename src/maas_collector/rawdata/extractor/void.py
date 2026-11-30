"""VoidExtractor implementation"""

import typing

from .base import BaseExtractor


class VoidExtractor(BaseExtractor):
    """extract nothing, without opening the file

    For an entry whose only job is its `backup`: the file is matched, handed to the
    extraction, which publishes no document, and backed up from the `finally` of
    `extract_from_file`, whatever its content (binary included).

    An entry without `extractor` loads too, but its extractor is None and the
    extraction fails with an AttributeError: the file is backed up, then the run
    fails, and for an archive the members after it are not processed.
    """

    def __init__(self, converter_map: dict = None):
        super().__init__(converter_map=converter_map)

    def extract(self, path, report_folder: str = "") -> typing.Iterator[dict]:
        """override: no document, and the file is never read"""
        yield from ()
