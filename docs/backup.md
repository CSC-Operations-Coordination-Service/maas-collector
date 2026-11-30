# Backup

A collector configuration may copy every file it ingests to a backup space. The
copy is driven by the `backup` key of the configuration, and it happens **after**
the extracted documents have been written to the database.

There are currently three backup types: `BackupLocal`, `BackupS3` and `BackupSFTP`
(the latter is not implemented yet).

## Usage

```json
{
    "other_collector_config": "...",
    "backup": {
        "type": "BackupLocal",
        "directory": "/tmp/backup"
    }
}
```

Keys common to every type:

| key | default | description |
| --- | --- | --- |
| `type` | - | `BackupLocal`, `BackupS3` or `BackupSFTP` |
| `directory` | - | mandatory root of the destination tree |
| `calendar_tree` | `false` | insert a `YYYY/MM/DD` tree under `directory` |
| `enable_gzip` | `false` | gzip the file before transfer, except for `.xlsx`, `.gzip` and `.zip` |
| `interface_name` | `null` | reported interface, defaults to the one of the collector configuration |
| `report_model` | `null` | model storing the transfer reports, see below |

The destination path is `directory[/YYYY/MM/DD]/<interface name>/<file name>`.

With an explicit key (used by the [continuous archive](archive)), the file goes to
`<directory>/<key>` on every destination (`<directory>/<key>.gz` when compressed)
instead. `object_key(interface_name, file_name, date)` builds the key of the archive
layout, `<interface_name>/[YYYY/MM/DD/]<file name>`: with `calendar_tree`, the date is
the UTC day of the date given (the publication date of the product), so a product keeps
the same object whenever it is transferred.

## FileSystem

```json
{
    "...": "...",
    "backup": {
        "type": "BackupLocal",
        "directory": "/tmp/backup"
    }
}
```

The backup creates the folders below `directory` (`YYYY/MM/DD`, the interface name)
but **not `directory` itself**: it must exist, as a mounted volume does. A missing
`directory` is a `KO` report (`FileNotFoundError`), so an unmounted path does not
silently fill the container's own disk.

## S3

A single file is uploaded to **every** bucket of `buckets`.

```json
{
    "...": "...",
    "backup": {
        "type": "BackupS3",
        "directory": "archive/ocn",
        "calendar_tree": true,
        "enable_gzip": false,
        "s3_endpoint_url": "http://minio:9000",
        "s3_signature_version": "s3v4",
        "s3_region": "us-east-1",
        "buckets": ["bucket-a"],
        "credentials": "backup-minio"
    }
}
```

`credentials` names the credential entry that holds the S3 keys, see "Credentials".

### Credentials

The S3 keys are never in a backup block, named or inline: `s3_access_key` and
`s3_secret_key` are refused there. They live in a credential entry whose name starts
with `backup-`, in the credential file or in the vault, like the credentials of an
interface:

```json
{
    "interfaces": [
        {
            "name": "backup-minio",
            "s3_access_key": "<access key>",
            "s3_secret_key": "<secret key>"
        }
    ]
}
```

- The entry holds **exactly** `s3_access_key` and `s3_secret_key`. An entry holding
  another field fails the backup at load, naming the field (never its value).
- The collector reads the entry with the other credentials and refreshes it with them
  (`CREDENTIAL_REFRESH_PERIOD`): a rotation reaches the next file backed up, without a
  restart.
- The keys are kept in the sensitive `backup_credentials` field of the configuration
  and merged into a copy of the block only when the backup object is built. The
  configuration is masked in the logs.
- An entry that is missing, or that holds only one of the two keys, fails the backup
  of the file (`Cannot backup` in the logs, and a failed file in a replay): the upload
  never falls back on the ambient credentials of the container.

## SFTP

Not implemented: instanciating it raises `NotImplementedError`.

```json
{
    "...": "...",
    "backup": {
        "type": "BackupSFTP",
        "directory": "/backup",
        "host": "sftp.local",
        "port": 22,
        "username": "...",
        "password": "..."
    }
}
```

## An entry that only backs up

To back files up without extracting anything from them, give the entry the
[`VoidExtractor`](voidextractor): it publishes no document and never reads the file,
so a binary file is backed up too.

## Named backups

A backup can be defined once, by a name, and shared by several entries. A configuration
file holds a `backups` key, **one file per backup**: `backups/<name>.json`, whose content
is `{"backups": [definition]}`, tagged with every service that may use it.

```json
{
    "backups": [
        {
            "name": "archive-a",
            "description": "the local archive",
            "type": "BackupLocal",
            "directory": "/data/archive-a",
            "calendar_tree": true
        }
    ]
}
```

| key | type | description |
| --- | --- | --- |
| `name` | string | `[a-z0-9][a-z0-9-]*`, at most 64 characters, unique among the files a service loads |
| `description` | string | optional |
| `type` | string | `BackupS3` or `BackupLocal` |
| `directory` | string | mandatory; for `BackupLocal` an absolute path in the container, without `..` |
| `calendar_tree` | boolean | default `false` |
| `enable_gzip` | boolean | default `false` |
| `report_model` | string or null | collector file backups only, see "Backup reports" |
| `buckets` | list of strings | S3 only, mandatory for S3; several buckets are mirrors |
| `s3_endpoint_url`, `s3_region`, `s3_signature_version` | string or null | S3 only |
| `credentials` | string | S3 only, mandatory for S3: the name of a credential entry, which starts with `backup-` |

- **Several buckets are mirrors.** Every file is written to every bucket: adding a
  bucket duplicates every new write, it does not add capacity.
- **A filesystem `directory` is an absolute path in the container.**
- **No secret in a backup block**, named or inline: `s3_access_key` and
  `s3_secret_key` are refused. They live in the credential entry named by
  `credentials`.

The rules are checked by `maas_collector.backup.named`.

### Using a named backup

An entry names the backup it uses:

```json
{
    "...": "...",
    "backup": "archive-a"
}
```

The name is resolved when the collector loads, for **every** entry, enabled or not,
against the `backups` of the files the service loads. An unknown name is a load error,
and so is a name defined by two files. The entry then backs up with the definition,
without its `name`, `description` and `credentials`, and the reports carry the
`backup_name`.

An inline block (an object, as in the examples below) stays accepted, without secret
fields: a local file with `s3_access_key` or `s3_secret_key` in a backup block no
longer loads, move them to a credential entry.

## Backup reports

A transfer that is not reported is invisible: a failed upload is logged as
`critical` but it does not stop the ingestion journal from advancing, so an
archive gap cannot be detected afterwards.

Setting `report_model` makes the collector store **one document per transfer**,
which answers what was backed up, where to, when, with what status and how long it
took. Leaving it out keeps the previous behaviour and writes nothing.

```json
{
    "...": "...",
    "backup": {
        "type": "BackupS3",
        "directory": "archive/ocn",
        "buckets": ["bucket-a", "bucket-b"],
        "report_model": "Backup"
    }
}
```

`report_model` names a model declared in the `models` array of any configuration
file, exactly like the `model` key of a collector. An unknown name raises at
startup rather than on the first backed up file.

The model shall declare these fields:

| field | type | description |
| --- | --- | --- |
| `filename` | `Keyword` | name of the file as transferred, ends with `.gz` when compressed |
| `source_filename` | `Keyword` | name of the ingested file, before any compression |
| `source_path` | `Keyword` | local path of the file actually transferred |
| `size_bytes` | `Long` | size of the transferred file |
| `compressed` | `Boolean` | whether the file was gzipped before transfer |
| `backup_type` | `Keyword` | `BackupS3`, `BackupLocal` or `BackupSFTP` |
| `destination` | `Keyword` | s3 bucket, local root directory or sftp host |
| `destination_path` | `Keyword` | full path of the file on the destination |
| `interface_name` | `Keyword` | interface of the collector configuration |
| `model_name` | `Keyword` | model of the ingested file |
| `start_time` | `Date` | when the transfer started |
| `end_time` | `Date` | when the transfer ended |
| `duration` | `Float` | transfer duration in seconds |
| `status` | `Keyword` | `OK` or `KO` |
| `error_type` | `Keyword` | exception class name when the status is `KO` |
| `details` | `Text` | error message when the status is `KO` |
| `origin` | `Keyword` | `collector` for the file backups, `archive` for the transfer stage of the archive |
| `backup_name` | `Keyword` | name of the named backup, empty for an inline block |
| `operation_id` | `Keyword` | operation that requested the transfer, empty for the file backups |
| `product_id` | `Keyword` | archived product; for a file an odata collector downloaded, the product it comes from; empty otherwise |
| `product_name` | `Keyword` | name of that product |
| `written_md5` | `Keyword` | MD5 of the object written, empty for the file backups |
| `catalogue_checksum` | `Keyword` | checksum announced by the catalogue, empty for the file backups |

The statuses are `OK` and `KO` for the file backups. The archive also writes
`REPLACED`, `SKIPPED` and `REQUESTED`.

Notes:

- **One document per transfer.** A file sent to three buckets produces three
  documents, so a partial failure is visible. A sidecar metadata file is reported
  like any other file.
- **The index is an event log, not a state record.** The identifier is the md5 of
  the file name, the destination, the destination path, the interface and the
  start instant, and documents are written with the `create` operation: replaying
  an ingestion appends new documents instead of overwriting the previous ones.
- **Reporting never breaks an ingestion.** A transport error is turned into a `KO`
  document, and a failure to store the reports themselves is logged and swallowed.

### Downloaded products (odata)

The odata collector downloads the products its `download_file_pattern` matches, and
hands each file to the entries matching its name (`parent_file_pattern`). Two things
come with that:

- **The product on every report.** The reports of every file of a product carry its
  `product_id` (the catalogue `Id`) and its `product_name`. For an archive, the members
  are backed up under their own names and the archive is deleted once unpacked:
  `product_name` is what finds them from the name of the archive.
- **A failed download is reported.** A download that answers outside 2xx, or that fails
  on the network, gives one `KO` document per destination, for each entry matching the
  product name whose backup has a `report_model`, like a failed transfer of the download
  manager. `error_type` is `DownloadError` for an HTTP status (its code and the start of
  the body are in `details`) and the class name of the `requests` exception otherwise
  (`ConnectionError`, `ReadTimeout`...). `filename` is the product name and
  `destination_path` stays empty: nothing was written. The report needs no S3 key.
  The download error is still raised, as before: the interface run fails, its journal
  does not move, and the next run downloads the product again. Each failing run writes
  new `KO` documents.

The mpip collector, which has its own download code, does neither.

## Improvments

- Support multiple backups strategy

```json
{
    "...": "...",
    "backup": [
        {
            "type": "BackupLocal",
            "directory": "/tmp/backup_on_system_a"
        },
        {
            "type": "BackupLocal",
            "directory": "/tmp/backup_on_system_b"
        }
    ]
}
```

- Support Mail backup

```json
{
    "...": "...",
    "backup": {
        "type": "BackupMail",
        "email_adress": ["maas@local", "backup@local"],
        "server_adress": "...",
        "...": "..."
    }
}
```

- Implement the SFTP backup
- Retention of the backup report index: nothing purges old yearly partitions
