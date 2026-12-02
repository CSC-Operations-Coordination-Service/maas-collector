# `VoidExtractor`

```{eval-rst}
:class:`maas_collector.rawdata.extractor.VoidExtractor`
extracts nothing and never opens the file.
```

It is for an entry whose only job is its [backup](backup): the collector matches the
file, runs the extraction, which publishes no document, and backs the file up, whatever
its content. A binary file, which the other extractors cannot read, is backed up the
same way.

## Basic usage

`VoidExtractor` takes no argument:

```json
{
    "interface_name": "AUXIP",
    "parent_file_pattern": "*REP__MACP_*.TGZ",
    "file_pattern": "*",
    "id_field": "",
    "routing_key": "",
    "no_credential": true,
    "model": "BackupOnlyFile",
    "backup": "support-on-demand",
    "extractor": {
        "class": "VoidExtractor"
    }
}
```

For an odata entry, a child entry like this one backs up the members of each downloaded
archive matched by `parent_file_pattern` (the archive itself is deleted once unpacked).
`file_pattern` selects the members; only regular files are extracted (from 3.14.5), so `"*"`
takes every file and skips the directories.
The parent entry downloads the archive only when its `download_file_pattern` matches it:
a custom recollect may override that key for one run.

The entry still names a `model`, as every entry does. It never receives a document, so
its index is never created, and one generic model can serve every such entry: a name, an
index that is never written and no field.

```json
{"models": [{"name": "BackupOnlyFile", "index": "raw-data-backup-only-file", "fields": []}]}
```

Its name is what the [backup reports](backup.md#downloaded-products-odata) show in
`model_name`. Give it a real index name rather than `""`: a model with an empty index matches
every index when searched, and an entry that pairs it with another extractor by mistake would
fail on its first document.

With a `report_model` on the backup, each backed up file gives a
[backup report](backup.md#downloaded-products-odata) that carries the name of the
downloaded product, and a product that cannot be downloaded gives a `KO` report: the
only documents such an entry writes.

## Why not an entry without `extractor`

An entry may omit `extractor`: it loads, with no extractor. But the extraction then fails
with an `AttributeError`. The file is still backed up (the backup runs in the `finally` of
the extraction), then the run fails, and for an archive the members after that file are
not processed.
