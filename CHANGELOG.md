# Changelog

## Unreleased

### HTTP collectors

- `SimpleHttpCollector` has a `"links"` mode (`"protocol_version": "links"`): it reads
  the page at `product_url` and collects each file it links to. `link_pattern` is a
  regular expression of the links, with a `name` group (the file name) and a `date`
  group (YYYYMMDD): a run collects the files dated from 7 days before its last collect,
  and a replay those of its window. Used for the ESA Sentinel-1/2 acquisition plans.
  A file that cannot be downloaded is logged and skipped, and the newer ones are still
  collected; the next runs try it again while it is in the 7-day window.
- In `"links"` mode the documents' `reportName` is the linked file's name instead of
  `product_url`, so the plan file each one came from (and its date) is known.
- HTTP collectors apply the configuration's `force_update`: when true, a document
  extracted again unchanged is still written (e.g. to take the newer file's `reportName`,
  which the unchanged check ignores).

### Journal

- The journal of a model writing to an alias now gets its last date: the documents
  were looked up under the alias name while OpenSearch answers with the index behind
  it, so each one logged `iter_callback not found` and the next run started from the
  refresh interval again.
- `journal_index` sets the index of a configuration's journal entries (default
  `maas-collector-journal`), so that a project can keep its own journal. Replays keep
  `maas-collector-replay-journal`.

### S3 collector

- `s3_prefix` limits the listing to a key prefix, and `s3_move_to` moves an object
  (`ingested/{date}/` for example) once it is ingested. See
  [the S3 collector](s3collector.md#prefix-and-move-after-ingest).
### Telemetry

- The collectors can send OpenTelemetry traces and metrics over OTLP, with
  `--telemetry` or `MAAS_TELEMETRY=1` and the new `telemetry` extra
  (`pip install "maas-collector[telemetry]"`). It is off by default, and the collector
  then behaves, logs and publishes as before. A `collect.file` span covers each
  extracted file and carries the origin interface as baggage; a `publish <exchange>`
  span covers each message, its trace context travelling in the AMQP headers, never in
  the body, so the consuming engine continues the trace. A chunked message starts a new
  trace linked to the files of its documents, and its baggage names the origin
  interfaces of those documents. A message that cannot be published, broker down
  included, is counted as an error. The `maas_collector_files`,
  `_file_duration`, `_documents`, `_documents_routed` and `_loop_duration` metrics, the
  published and returned message counters, the OpenSearch time per interface and the
  flow-map topology (nodes and published routes) are recorded. Set
  `OTEL_EXPORTER_OTLP_ENDPOINT=http://alloy:4318`,
  `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`, `MAAS_DEPLOYMENT={{.Service.Name}}` and
  `MAAS_INSTANCE_ID={{.Service.Name}}.{{.Task.Slot}}` on the service. A replay run by
  the operator worker gets `MAAS_INSTANCE_ID=<worker instance>-replay-<lane>`. See
  `docs/telemetry.md`.
- maas-collector requires the maas-model that follows 3.3.0: 3.3.0 does not have the
  telemetry arguments the publisher passes, even when telemetry is off.

## Version 3.14.8

Released 2026-12-11. A fix release: the `rosftp` collector can log in with paramiko 3.

### Read-only SFTP collector

- The publickey login signs with `ssh-rsa` when the server sends no `server-sig-algs`
  (a server without RFC 8332), as paramiko 2 did, and keeps `rsa-sha2-512` with a server
  that sends the list. On 3.14.6 and 3.14.7 the login signed with `rsa-sha2-512` either
  way, and the DLR SFTP server of the `rosftp` interfaces (ProFTPD mod_sftp) refused it:
  `Authentication (publickey) failed` (prod, 2026-12-11, rolled back to 3.14.1). The
  3.14.7 entry says 3.5.1 "connects": it passes the key exchange, not the login.
- The collector builds a `paramiko.ServiceRequestingTransport` (paramiko 3.2) instead of a
  `Transport`. Checked against ProFTPD 1.3.6 and OpenSSH 9.2 in local containers, not
  against DLR.

## Version 3.14.7

Released 2026-12-11. A security release: 3.14.6 with a newer image, nothing else in the code.

### Image

- The images (collectors and the operator worker) move from Debian 12 (bookworm, OpenSSL 3.0)
  to Debian 13 (trixie, OpenSSL 3.5), like the maas-cds image, and upgrade their packages from
  the Debian security archive at build time (not fatal when the build cannot reach it).
- paramiko stays on 3.x: paramiko 5, which fixes PYSEC-2026-2858 (RSA with SHA-1), cannot
  connect to the DLR SFTP server of the `rosftp` interfaces, whose host key signs only with
  `ssh-rsa` (checked 2026-12-11 from the `rosftp` node: 3.5.1 connects, 5.1.0 fails with
  "no acceptable host key").

## Version 3.14.6

Released 2026-12-11. A security release: 3.14.5 with newer dependencies, nothing else.

### Dependencies

- paramiko 2.8.0 → 3.5 (`paramiko>=3.4.0,<4`): Terrapin (CVE-2023-48795) and PYSEC-2022-166.
  paramiko 3 drops the old SSH algorithms and DSA keys: a server that offers only those is
  refused. It stays below 4, because `pysftp` 0.2.9 imports `paramiko.DSSKey`, removed in 4.
- The image upgrades the setuptools bundled with the python image, which vendored
  jaraco.context 5.3.0 and wheel 0.45.1 (GHSA-58pv-8j8x-9vj2, GHSA-8rrh-rw8j-w5fx).

## Version 3.14.5

Released 2026-12-02.

### Collectors

- The odata, mpip and ftp collectors extract only the regular files of an archive (tar and zip).
  A directory entry matched by `file_pattern` (`"*"` for an entry that takes every member)
  was handed to the extraction: its backup failed and the cleanup's `os.remove` failed the
  run, skipping the later members.

## Version 3.14.4

Released 2026-11-30.

### Extractors

- `VoidExtractor`: extracts nothing and never opens the file, for an entry that only
  backs its files up. A binary file is backed up too, and the run does not fail. An
  entry without `extractor` loads, but its extraction fails with an `AttributeError`
  after the backup, which fails the run and skips the later members of an archive.

### Backup reports

- The odata collector stamps the downloaded product on the backup reports of its files:
  `product_id` (catalogue `Id`) and `product_name`. The members of an archive are found
  from the name of the archive, which is deleted once unpacked.
- A product the odata collector cannot download (HTTP status outside 2xx, network
  error) gives one `KO` backup report per destination, for each matching entry whose
  backup has a `report_model`: `error_type` `DownloadError` or the `requests` exception,
  empty `destination_path`. Before, only the logs said so. The error is still raised,
  so the run fails and the product is downloaded again by the next one. Not done by
  the mpip collector.

## Version 3.14.3

Released 2026-11-26. This entry and the fallback and SonarQube versions came after the
tag, which was pushed without its release commit.

### Quality disclaimers

- The PDF parser frees each page once read. pdfplumber kept every parsed page until the
  file was closed: 2.4 GB for the 304 pages of disclaimer #4, and the disclaimer
  collector was OOM-killed at its 1 GiB limit on every pass (prod, 2026-11-26). Over the
  427 PDFs, the peak is now 65 MB or less, except #2 (about 780 MB, one page of 96,450
  vector curves).

## Version 3.14.2

Released 2026-11-26.

### Quality disclaimers

- The PDF parser reads more disclaimers and more of their product names:
  - the title block is found when the text extraction mixes digits into the logo
    letters (`S9E2N TINEL-1 Quality Disclaimer`) or puts `No. <n>` on a line before
    the title. Before, such a PDF was not recognised at all, product list included;
  - a product name without the `.SAFE` suffix is read, and kept as written: many
    disclaimers list their products that way;
  - the Level-0 classes `C` and `N` are read (`S1A_IW_RAW__0CSH_...`), besides `S`
    and `A`, and so are the ETA products (`S1A_IW_ETA__AXDV_...`, whose
    `processing_level` is `None`) and the polarisations `HH`, `HV`, `VH` and `VV`;
  - a product listed in a table row, its name then other columns, is read from the
    first word of the line.
- Over the 424 disclaimers SAR-MPC published as PDF on 2026-11-26, the parser now
  recognises all 424 instead of 389, and reads 129,673 product names in 324 of them
  instead of 96,438 in 218. It still skips the wildcard patterns
  (`S1A_EW_*SDH_..._*`, 25 disclaimers) and the `_CARD_BS` names.
- A disclaimer collected before this version keeps its old fields until it is
  collected again: the collector does not collect an unchanged disclaimer twice.

## Version 3.14.1

Released 2026-11-05.

### HTTP collectors

- A query answered 429 (rate limit, like the CDSE WAF) or 503 no longer fails the
  interface at once: it is sent again up to 5 times, 0, 10, 20, 40 then 80 s apart, or
  after the `Retry-After` of the answer. Only GET is retried; timeouts, connection
  errors and other statuses still fail at once. The tuning is
  `HttpConfiguration.status_retries` and `status_backoff_factor`.
- A failing replay waits 10 s before its first retry, then twice as long at each
  retry, up to 120 s, instead of 10 s every time. With the default `--replay-retry`
  of 1024, an interface that never recovers now retries for about 34 hours instead of
  about 3: give a lower `--replay-retry` to give up sooner (the operator passes 3).

## Version 3.14.0

Released 2026-10-30. Upgrade note: see "Satellite unavailability reports" before moving a collector that loads `SatUnavailabilityExtractor`.

### Satellite unavailability reports

- `SatUnavailabilityExtractor` is removed: the `REP__SUP__` reports are extracted with
  the `XMLExtractor`, the header and report fields anchored on the root with
  `root_path`. It read the subsystem text from `<Comment>` only, so the reports of the
  new "Unavailability Tool" format, where it is `<Description>`, had no comment. The
  extractor args read both formats, and also extract the file header, the identifier,
  the status and the category of the new one: see `SATU_EXTRACTOR_ARGS` in
  `tests/test_extractor_satu.py`. `start_time` and `end_time` keep their `UTC=` prefix,
  so the documents keep their ids.
- **Before upgrading**, switch the `Satellite-Unavailability` collector to these args
  and add the new fields to the `SatUnavailabilityProduct` model: a configuration still
  naming `SatUnavailabilityExtractor` no longer loads. The `XMLExtractor` has read
  `root_path` since 3.12.0, so the configuration can move first.

### Named backups

- A configuration file may hold `backups`, one definition per file
  (`backups/<name>.json`): a name, a type (`BackupS3` or `BackupLocal`), a directory,
  the S3 buckets, endpoint, region and signature version, and the name of the
  credential entry holding the S3 keys. The rules are in `docs/backup.md` and checked
  by `maas_collector.backup.named`.
- Configuration validation knows `backups`: `s3_access_key` and `s3_secret_key` are
  refused in any backup block, a definition or an inline block (an S3 block names a
  `credentials` entry), an `@` in an `interface_name` is refused, and an entry may not
  use the same backup as its file `backup` and in its `archive` rule. Checked together,
  the files of a service must define every backup named by an entry (enabled or not)
  or an archive rule, and every `report_model` (`ConfigIntegrityError`).
- A collector entry names its backup with `"backup": "<name>"`. The name is resolved
  when the collector loads, for every entry, enabled or not; an unknown name is a load
  error. The loader itself refuses `s3_access_key` and `s3_secret_key` in a backup
  block: a local file with them no longer loads, move them to a credential entry.
- The S3 keys of a backup live in a credential entry named `backup-…` (in the
  credential file or the vault), holding only `s3_access_key` and `s3_secret_key`; the
  backup names it in `credentials`. The collector reads it with the other credentials,
  refreshes it on rotation, keeps the keys in a sensitive field of the configuration
  (masked in its representation) and merges them into a copy of the block when the
  backup object is built. An entry with another field fails the backup at load, naming
  the field; an entry missing or with one key only fails the backup of the file, never
  an upload with the ambient credentials.
- `ConfigStore` refuses, for every write (publish, rollback, delete), a reference left
  dangling (an entry or an archive rule of an affected service naming a backup the
  service does not load, a backup naming a report model the service does not define:
  `ConfigIntegrityError`), and a change of the destination of a backup that has reports
  (`BackupDestinationError`: `type`, `s3_endpoint_url`, `directory`, `calendar_tree`,
  `enable_gzip` or a removed bucket; a name with reports cannot move to another path).
  The guard reads `raw-data-backup*` (`ConfigStore(report_index=...)`), so the account of
  `config` and of the backend needs read access to it. `cli.config` and the backend
  share both checks.
- `config import` publishes the models, then the backups, then the entries, so that the
  store does not refuse entries that name a backup of a later path. A report model
  must be defined in a `models` file, not inline by the entry that uses the backup.

### Safe configuration validation

- `validate_config_sources(..., evaluate=False)` validates a configuration without
  evaluating any lambda or converter: each `python` string is parsed and must be a
  lambda without default argument, and the class and the argument names of an
  extractor are checked against its signature (`rawdata/extractor/static.py`).
  `build_collector_configuration` takes the same `evaluate` flag, and
  `ConfigStore(client, index, evaluate=False)` validates its publications and
  rollbacks that way, for a service that must not execute what it validates.

### Backup reports

- A backup report carries `origin` (`collector`, or `archive` for the transfer stage),
  `backup_name`, `operation_id`, `product_id`, `product_name`, `written_md5` and
  `catalogue_checksum`, and the statuses `REPLACED`, `SKIPPED` and `REQUESTED` exist
  next to `OK` and `KO`. Add the seven fields to the model that stores the reports.
- The filesystem backup no longer creates its `directory`: when it does not exist, the
  transfer is a `KO` report, so an unmounted path does not fill the disk of the
  container. Create the directory, or mount it, before upgrading.
- A replay exits with status 74 when files could not be backed up to every destination
  (a failed transfer, or the "Cannot backup" path), after collecting everything it
  could, and prints `backup failed: <count> files to <backup>` as its last line; status
  1 still wins when an interface exhausted its retries. The operator worker reports
  `N files could not be backed up to <backup>`. Live mode is unchanged.
- `CollectorBackupS3Configuration` marks `s3_access_key` and `s3_secret_key` as
  sensitive and masks them in its representation.

### Custom recollects

- `maas_collector.rawdata.operator.overrides` holds what a custom recollect may change
  in a collector entry: the allowlist (`odata_query_filter`, `download_file_pattern`,
  `product_per_page` and `interface_credentials` of an odata entry; `jql_query` and
  `interface_credentials` of a jira entry), the structural checks that keep the replay
  window in a custom query, the archive choice (`backup`, `backup_version`,
  `duplicates`, `force`) and `merge_overrides`. The rules are in
  `docs/custom_recollect.md`.
- The replay option `--replay-requested-by` (variable `REPLAY_REQUESTED_BY`, default
  empty) tells the collector who asked for a replay (`ReplayArgs.requested_by`). The
  operator worker passes the requester of the request to its child.
- The operator worker has a custom lane beside each lane (`custom-short`, `custom-long`),
  with the queue `maas-operator-<service>-replay-custom-<lane>` bound to the key
  `maas.operator.<service>.replay-custom.<lane>` only. A custom request names its
  interface `<interface>@custom`, with the real name in `interface`, and carries
  `overrides`, `configuration` and `archive`. A custom lane shares the slot (lock and
  health check port) of its plain lane, and a custom request on a plain lane is refused.
  The handler applies the overrides and the archive choice to the interface's entry in
  the configuration copy and validates the copy statically before it starts the child.
- Single-lane mode: `--operator-single-lane` (`OPERATOR_SINGLE_LANE`, default false)
  runs one lane, `single`, that takes the four replay keys of the service on one queue
  and replays one request at a time. When switching a service to it, delete the plain
  `-short` and `-long` queues of its earlier worker: they stay bound and keep receiving
  copies of the requests.

### Configuration schema

- `maas_collector.rawdata.configschema.configuration_schema()` describes the configuration
  of maas-collector for the configuration builder: the keys of every collector class
  (type, default, required, sensitive, overridable, group, description), the arguments
  of the extractors, the backup definitions, the archive rule, the secret keys, the
  window rules and the shapes of the models, the amqp chunk sizes and the extractor
  block. A test fails when a field looks like a credential and nobody classified it.
  See `docs/configuration_schema.md`.

### Continuous archive

- An odata collector entry may declare an `archive` rule (`backup`, `duplicates`,
  `fields`, `download`): every product indexed through it is archived once into that
  named backup by the transfer stage. The rule is parsed when the configuration is
  built (`ODataCollectorConfiguration.archive_rule`) and checked by the validation in
  both modes: only odata entries can archive, and never into the entry's own `backup`.
  See `docs/archive.md`.
- The collectors and the transfer stage speak through transfer requests: exchange
  `maas-transfer-exchange` (topic, durable), routing key `maas.transfer.<service>`,
  queue `maas-transfer-<service>`, published mandatory and confirmed. The wire format is
  in `docs/archive.md`.
- The backup sinks write at an explicit key: `backup_file(config, path, key=...)` puts
  the file at `<directory>/<key>` on every destination (`.gz` appended when compressed),
  and `object_key(interface_name, file_name, date)` builds the stable archive key
  `<interface_name>/[YYYY/MM/DD/]<file name>` from the UTC day of the product's
  publication date. Without a key the layout is unchanged.
- After a run, the collectors hand the documents of an entry with an `archive` rule to a
  transfer requester: live, the created and updated documents, in batches of 10; in
  replay, every extracted document, unchanged ones included (their stored index is kept
  by `ActionIterator.unmodified_documents`), without sending the product messages again.
  A replay with an operation id writes a `REQUESTED` report per product first. A refused
  live request is published again at the next loop; a replay that could not send
  requests exits with status 69 and prints `transfer requests failed: <count>
  documents` as its last line (status 1 and the backup line keep their rules: see
  `docs/replay.md`). A collector with an archive rule needs `CONFIG_SERVICE`, or its
  configuration does not load.
- The operator worker starts its replay child with `--config-service=<service>`, so the
  archive requests of the child go to the transfer stage of the service. A child that
  exits 69 (`TRANSFER_FAILED_EXIT_CODE`) fails the operation with `N documents could not
  be sent to the transfer stage`, and names the files that could not be backed up on a
  second line when there were some.
- A new service, `python -m maas_collector.rawdata.cli.transfer --config-service
  <service>` (`maas_collector.rawdata.transfer.stage`), archives the products of the
  transfer requests: it reads the document, applies `duplicates`, downloads the product
  as a stream to a `mkdtemp` directory (the token goes to the configured host only, a
  redirect is followed without it), checks its size and checksum, uploads it to every
  missing destination of the backup the request names at the object key
  `<directory>/<interface>/[YYYY/MM/DD/]<name>`, and writes one archive report per
  destination (`OK`, `REPLACED`, `SKIPPED`, `KO`). Retries are bounded
  (`TRANSFER_MAX_ATTEMPTS`, `TRANSFER_RETRY_DELAY`, `TRANSFER_MAX_DOWNLOAD_SECONDS`).
  Requests are acknowledged on receipt; a stop publishes the documents it left again.
  A conflict (a product seen again with another checksum) is recorded in the index
  `maas-archive-conflict` until a later transfer resolves it. Start one stage per
  collector service before using an archive rule: it declares the queue of the service.
- `maas_collector.rawdata.transfer.gaps.find_gaps` lists the products of an archived
  interface indexed more than a delay ago with no outcome report (`OK`, `REPLACED`,
  `KO`, `SKIPPED`) in a backup: the gaps a crash or an unpublished request leave. The
  model of the entry must declare an `interface_name` field (a `ValueError` otherwise).
  The test fake of OpenSearch understands `range` queries.

## Version 3.13.0

### Operator image

- `Dockerfile.local` and `Dockerfile.registry` take a build-arg `PACKAGE_EXTRAS` (empty by
  default), and the CI builds a second image, `maas-collector-operator`, with
  `PACKAGE_EXTRAS=operator`: the operator worker needs maas-engine, which the collectors'
  image does not carry. The collectors' image is unchanged. The operator image goes to the
  Nexus Docker registry only, with no SBOM, scan or signature yet.

### Operator worker

- The replays of the operator worker run on the replay worker of maas-engine
  (`maas_engine.replay`, maas-engine after 3.1.0): the queue polling, the child process with
  its deadline, and the operation record are no longer a copy kept here. What stays is
  specific to the collector: `rawdata/operator/handler.py` (the interface lookup in
  the configuration index, the copy of the configuration, the command and the
  environment of the child), and the product check. The operator worker now needs
  maas-engine: `pip install "maas-collector[operator]"`. Its options, queues, messages
  and records are unchanged.
- A child that ignores the termination asked at a stop is killed after 10 s as before,
  but no longer up to 30 s late: that was the progress interval.
- `maas_collector.rawdata.operator.records` and the `ChildRunner` and `ReplayLane` of
  `operator.replay` are gone, replaced by `maas_engine.replay`'s.

### Replay

- A replay collects exactly `--replay-start-date` to `--replay-end-date`. The
  `end_date_time_offset` and `odata_start_offset` of the interface configuration
  now apply to live collection only, they no longer shift the window of a replay.
- A replay exits with status 1 when an interface exhausted its retries, so that a
  caller running it as a child process can tell a failed replay from a successful one.
  A replay refused before collecting anything, for a disabled or unknown interface or
  a jira one without `end_point`, exits with status 1 too, the error being logged.
- Jira interfaces can be replayed over a window: the `jql_query` of the interface must
  contain `updated > {date_criteria}`, which a replay turns into the window bounds.

### Collector configuration

- A collector entry accepts `enabled: false` to be disabled without being deleted: the
  collector does not load it, a replay of it fails with "<name> is disabled", and the
  interface monitor does not probe it. A non-boolean `enabled` is rejected by the
  configuration validation.

- `config sync <out-dir> [--service S ...]` brings the configuration index into a
  folder as `<out-dir>/<service>/<path>`: it rewrites only the files whose content
  changed and removes only the files it wrote itself (listed in
  `.maas-config-sync.json` of each service folder) that are no longer current, so
  other files of the folder, such as credentials, are never touched.

### Operator worker

- `python -m maas_collector.rawdata.cli.operator_worker` serves the replay and check
  requests of one collector service (`CONFIG_SERVICE`, required) published by the
  operator backend on the `maas-operator-exchange` topic exchange, one thread per
  queue: `maas-operator-<service>-replay-short` (windows of 24 h at most) and `-long`,
  each one replay at a time, and `maas-operator-<service>-check`, answered while
  replays run. A replay copies the service configuration from the index to a temporary
  folder, runs the odata or jirax collector on it as a child process, and records
  RUNNING, then DONE or FAILED with the exit code and the last output lines; the child
  is killed at the lane timeout even when it prints nothing, and a disabled, deleted,
  missing or non-replayable interface, or a configuration file the copy skipped, fails
  the operation with the reason. The child gets `--replay-retry 3`
  (`OPERATOR_REPLAY_RETRY`), so that a dead interface does not hold its lane for hours
  with the 1024 retries of the collector. A replay request is acknowledged on receipt
  and never redelivered: one lost to a crash keeps its record RUNNING. A malformed
  request is logged and skipped, its record FAILED when it has an `operation_id`. A
  check takes a product of an odata v4 interface by name or id, asks the interface
  live with its credentials, runs the extraction of the interface on the answer to get
  the document maas would store, and replies it with the stored one and their
  differing fields, `reportName` and `ingestionTime` left out; a product the interface
  no longer has is still looked up in maas by its `id_field`, and a quote in a name is
  escaped as `''` in the filter. The interface and its token
  request get 20 s at most (`OPERATOR_CHECK_TIMEOUT`), the backend waiting 30 s. A
  missing, disabled, non odata or odata v3 interface, an error answer of the
  interface, a product the extraction refuses or a malformed request is an error
  reply. The reply goes to `reply_to` on the default exchange with the
  `correlation_id` of the request and expires after 60 s; a check without `reply_to`
  is dropped. SIGTERM and SIGINT stop taking requests, terminate the running
  collectors and start no other. The `OPERATOR_*` settings are described in
  `docs/operator_worker.md`.

## Version 3.12.0

### Collector configuration in OpenSearch

- Collectors can read their configuration files from an OpenSearch index instead of
  `-c` / `-d`: set `CONFIG_BACKEND=opensearch` (`--config-backend`) and
  `CONFIG_SERVICE` (`--config-service`), the service whose files to load. The files
  stay the default (`CONFIG_BACKEND=file`).
- The index, `maas-collector-config` by default (`CONFIG_INDEX`, `--config-index`),
  holds one document per version of a file, `<path>@<version>`, with its services,
  author, date and comment. The current version of each path is flagged `latest`, and
  a deletion is a tombstone version. The mapping is strict, and the file content is
  stored without being indexed.
- A running collector checks its files at the start of a loop, once
  `CONFIG_REFRESH_PERIOD` seconds (`--config-refresh-period`, default 300) have passed.
  When they changed and it can load the new ones, it logs
  `configuration changed: <path> v3→v4, ... restarting` and exits with code 75, for
  its orchestrator to restart it on the new files. A new set it cannot load is logged
  as `configuration change rejected: <path>@<version>: <reason>` and ignored until it
  changes again. When OpenSearch cannot be read, the collector keeps its files and
  checks again at the next period. `CONFIG_REFRESH_PERIOD=0` turns the checks off.
- At startup, a collector with `CONFIG_BACKEND=opensearch` stops when
  `CONFIG_SERVICE` or the OpenSearch connection is not set, when OpenSearch cannot be
  read, or when the index has no file for its service. The configuration is read
  through the collector's OpenSearch connection, so `ES_VAULT_PATH` works too.
- New administration CLI, `python -m maas_collector.rawdata.cli.config`: `init`,
  `import` of a deploy tree (with `--dry-run`), `export`, `list`, `get`, `history`,
  `diff`, `put`, `rollback` and `delete`. It checks every version before publishing
  it, refuses credential files, and refuses a publication based on an outdated
  version. It reads the OpenSearch connection like the collectors, including
  `ES_VAULT_PATH`.
- A version is refused when the collectors could not start on it: an `amqp` section
  that is not an object of routing keys to objects with a positive integer
  `chunk_size`, `collectors` or `models` that are not lists, or, for the interface
  monitor, a set without its monitoring entry. A service name is a single directory
  name (`odata`, `monitor-main`), and `export` skips any document that would be
  written outside its output directory.
- The interface monitor finds the configurations of the interfaces it probes among
  the files of its own service. It now stops its probe retries when it exits, so a
  restart on a new configuration does not leave the process hanging.
- Write access to the index means code execution in the collectors, as
  configurations hold Python lambdas: give the collectors read-only access. New
  `docs/opensearch_config.md` covers the documents, the CLI, the move from files, the
  roles, Dashboards and the restart behaviour.

### Changes

- The check meant to refuse a configuration file without collector entries never
  ran, as it tested a generator. It is removed, so files holding only `models` or
  only `amqp` keep loading, from files and from the index alike.
- `FileCollector.get_configs()` takes a `ConfigSource` instead of a path, and the
  `config_files` property is replaced by `config_provider` and `config_sources`.
  `configuration.load_json()` and `Messenger.load_config_file()` are unchanged, and
  rely on the new `load_json_dict()` and `load_config_dict()`.
- The chunk sizes of a configuration file are checked: a malformed `amqp` section,
  which used to fail with a `TypeError` or an `AttributeError`, now stops the
  collector with a `ValueError` naming the routing key.

### Requirements and upgrade

- No new dependency. A collector that sets none of the new variables runs as before.
- The deployments move one service at a time: see `docs/opensearch_config.md`.

## Version 3.11.0

### Credentials from OpenBao / HashiCorp Vault

- Collectors can read their credentials from an OpenBao or HashiCorp Vault KV version 2
  engine instead of the credential file: set `CREDENTIAL_BACKEND=vault`
  (`--credential-backend`). The credential file stays the default
  (`CREDENTIAL_BACKEND=file`).
- Each entry of the credential file becomes one secret,
  `<VAULT_KV_MOUNT>/<VAULT_PATH_PREFIX>/<entry name>`, holding the same attributes
  without `name`. Interfaces find their entries as before, by `interface_credentials`
  then `interface_name`.
- New settings, each with a matching `--vault-*` option: `VAULT_ADDR`, `VAULT_KV_MOUNT`
  (default `secret`), `VAULT_PATH_PREFIX` (default `maas-collector`),
  `VAULT_AUTH_METHOD` (`approle`, the default, or `token`), `VAULT_ROLE_ID`,
  `VAULT_SECRET_ID_FILE`, and `VAULT_TOKEN_FILE` (without it, `VAULT_TOKEN` is used).
  To check the vault certificate against a private CA, set `VAULT_CACERT` or
  `VAULT_CAPATH`.
- Behind an egress proxy, list the vault host in `NO_PROXY` and `no_proxy`. The vault
  client follows `https_proxy`, and an egress proxy usually refuses the vault port,
  which stops the collector at startup.
- At startup, the collector stops when the vault settings are incomplete, when the
  vault cannot be read, or when the vault policy denies one of the entries it looks up.
  When none of its entries is found, it logs an error naming `VAULT_KV_MOUNT` and
  `VAULT_PATH_PREFIX`, then starts without credentials.
- The collector looks up the entries named after the `interface_credentials` and the
  `interface_name` of every configuration, even names without a secret, and the vault
  refuses a path outside its policy even when nothing is stored there. So the policy
  has to allow reading all these names: a wildcard on the prefix, like
  `secret/data/maas-collector/cds/*`, covers them.
- The interface monitor reads the credentials of every interface it probes, so its
  vault policy has to cover the names of these interfaces too.
- New `scripts/credentials_to_vault.py` copies a credential file to the vault, one
  secret per entry, and keeps the value types. It uses `VAULT_ADDR` and `VAULT_TOKEN`
  (a token allowed to write under the prefix), and its `--kv-mount` and `--path-prefix`
  default to `VAULT_KV_MOUNT` and `VAULT_PATH_PREFIX`. `--dry-run` lists what it would
  write. It prints entry and attribute names, never values. Run it where maas-collector
  is installed.
- New `docs/vault.md` covers the secret layout, the vault policies and AppRole set-up,
  deployment, the OpenSearch and AMQP connections, the move from a credential file,
  rotation and vault outages.

### Credential refresh without restart

- Collectors read their credentials again at the start of a loop, once
  `CREDENTIAL_REFRESH_PERIOD` seconds (`--credential-refresh-period`, default 300) have
  passed since the last read, so they use a rotated secret without a restart. A replay
  also refreshes them between its retries once the period has passed, and the
  interface monitor refreshes the interfaces it probes. The collector logs the names of
  the changed entries, never their values: `Credentials changed for <entries>`.
- The refresh applies to the credential file too, when the file changes in place. Set
  `CREDENTIAL_REFRESH_PERIOD=0` to read the credentials only at startup, as before.
- When a refresh fails, for example during a vault outage, the collector keeps
  collecting with the last credentials it read and tries again at its next loop. It
  logs one traceback, then one line per loop.
- An entry the vault policy no longer allows the collector to read keeps its current
  values, with a warning at each refresh. The other entries are still refreshed.
- An attribute removed from an entry keeps its value until the collector restarts, and
  a warning names it.

### OpenSearch and AMQP connections from the vault

- `ES_VAULT_PATH` and `AMQP_VAULT_PATH` (`--es-vault-path`, `--amqp-vault-path`) name
  the vault secret holding the `url`, `username` and `password` of each connection, in
  place of `ES_URL`, `ES_USERNAME`, `ES_PASSWORD` and their `AMQP_*` counterparts. The
  path is the full path in the `VAULT_KV_MOUNT` engine; `VAULT_PATH_PREFIX` does not
  apply. The vault is read with the same `VAULT_*` settings as the credentials,
  whatever the `CREDENTIAL_BACKEND`.
- The connections are read once, at startup. After changing a connection password in
  the vault, restart the services. A missing secret, a secret without `url` or an
  unreachable vault stops the collector at startup.
- When a vault path is set, the url, username and password variables of that
  connection are ignored, and a warning names the ones still set (never their values).
  Without a vault path, the collector uses them as before.
- The username and password stored in the vault may contain any character, like `/`,
  `#` or `%`: the collector percent-encodes them in the connection URL. The `ES_*` and
  `AMQP_*` variables are still used as they are, so a special character there still
  has to be percent-encoded by hand.

### Fixes

- A failing interface, for example one with bad credentials or an unreachable
  endpoint, no longer makes the collector skip the interfaces after it in the loop. The
  collector logs `Cannot collect interface <name>` with the traceback and moves on to
  the next interface. This applies to the HTTP-based collectors (OData, MPIP, Simple
  HTTP, Loki, Weather, Disclaimer) and to the S3, FTP, JIRA extended and read-only SFTP
  collectors. A replay still retries a failing interface.
- The debug message of `Messenger.setup()` no longer shows the AMQP password. The
  collector entry points do not call this method, so this message never reached their
  logs.
- `docs/common_options.md` had wrong entries:
  - It named `ES_IGNORE_CERTS_VERIFICATION`, which nothing reads. The variable is
    `IGNORE_CERTS_VERIFICATION`, and any non-empty value turns the OpenSearch
    certificate verification off, even `False`.
  - It named `WORKING_DIRECTORY`, which nothing reads either. The working directory
    comes from `WORKING_DIR`, and defaults to `/tmp`.
  - The health check port defaults to 80, not 8127. The images set
    `HEALTHCHECK_PORT=8080`.
  - The OpenSearch and AMQP url, username and password have no default value.

### Requirements and upgrade

- maas-collector now requires maas-model 3.1.0 or later, below 4, with its `vault`
  extra, which brings `hvac`. The requirement reads `maas-model[vault]>=3.1.0.dev0,<4`
  so that development builds also accept the maas-model development builds.
- A collector that sets none of the new variables runs as before, apart from the
  credential file refresh and the fixes above.
- To move a stack's credentials to the vault, write its entries with
  `scripts/credentials_to_vault.py` (with `--dry-run` first). Then set
  `CREDENTIAL_BACKEND=vault` and the `VAULT_*` settings, and remove `CREDENTIAL_FILE`,
  which the vault backend does not read.
- To move the connections, write the OpenSearch and AMQP secrets and set
  `ES_VAULT_PATH` and `AMQP_VAULT_PATH`, with the `VAULT_*` settings and the secret id.
  Then remove `ES_URL`, `ES_USERNAME`, `ES_PASSWORD`, `AMQP_URL`, `AMQP_USERNAME` and
  `AMQP_PASSWORD`. Keep the other `ES_*` and `AMQP_*` settings, like `ES_TIMEOUT` or
  `AMQP_EXCHANGE`.
- Then rotate the passwords these six variables held in plain text. Other services
  often share these credentials: rotate a password once every service using it reads
  it from the vault, or update the other services in the same window. The services
  that read the vault use a new password only after a restart. See `docs/vault.md`.

Earlier versions are only recorded in the git history.
