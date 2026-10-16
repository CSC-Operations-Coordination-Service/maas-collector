"""Data file collector 天気はいいです"""

from collections.abc import Iterable
import copy
import dataclasses
import datetime
import fnmatch
import gc
import itertools
import logging
import os
import re
import signal
import time
import traceback
import typing
import socket

from urllib.parse import urlparse

from functools import cached_property

from maas_collector.backup import instanciate_collector_backup
from maas_collector.backup.backup import OK
from maas_collector.backup.backup import BackupReport
from maas_collector.backup.backup import CollectorBackupConfiguration
from maas_collector.backup.named import (
    SECRET_FIELDS,
    apply_named_backup,
    backup_definitions,
)
from opensearchpy.helpers import parallel_bulk
from opensearchpy.connection.connections import connections as es_connections

from maas_model import MAASRawDocument, MAASMessage, telemetry
from maas_model.telemetry import metrics, semconv

from maas_collector.health import health
from maas_collector.health.serverthread import ServerThread

from maas_collector.rawdata.backup_report import BackupReportWriter
from maas_collector.rawdata.model import ActionIterator
from maas_collector.rawdata import extractor
from maas_collector.rawdata.configuration import load_json_dict, get_model
from maas_collector.rawdata.configprovider import (
    ConfigProvider,
    ConfigSource,
    ConfigStoreArgs,
    ConfigValidationError,
    build_config_provider,
    describe_config_changes,
    validate_config_sources,
)

from maas_collector.rawdata.messenger import Messenger, _unique_contexts
from maas_collector.rawdata.replay import ReplayArgs
from maas_collector.rawdata.telemetry import (
    collector_file_scope,
    node_name,
    setup_telemetry,
)

from maas_collector.rawdata.collector.credentialmixin import CredentialMixin
from maas_collector.rawdata.collector.credentialprovider import VaultArgs

from maas_collector.rawdata.meta import IngestionMeta

# exit code of a collector that stops to restart on a new configuration: EX_TEMPFAIL
CONFIG_CHANGED_EXIT_CODE = 75

# exit code of a replay CLI when an interface exhausted its retries
REPLAY_FAILED_EXIT_CODE = 1

# exit code of a replay CLI when files could not be backed up: distinct from
# REPLAY_FAILED_EXIT_CODE and from CONFIG_CHANGED_EXIT_CODE
BACKUP_FAILED_EXIT_CODE = 74

# last line of a replay CLI that exits with BACKUP_FAILED_EXIT_CODE, which the
# operator worker parses to tell the operator what could not be backed up
BACKUP_FAILURE_FORMAT = "backup failed: {count} files to {backup}"

BACKUP_FAILURE_LINE = re.compile(
    r"backup failed: (?P<count>\d+) files to (?P<backup>.+)"
)

# exit code of a replay CLI when transfer requests of the archive could not be sent:
# the first code from 69 (EX_UNAVAILABLE) up that is none of the other three
TRANSFER_FAILED_EXIT_CODE = next(
    code
    for code in itertools.count(69)
    if code
    not in (CONFIG_CHANGED_EXIT_CODE, REPLAY_FAILED_EXIT_CODE, BACKUP_FAILED_EXIT_CODE)
)

# last line of a replay CLI that has transfer failures, which the operator worker
# parses to tell the operator how many documents were not requested
TRANSFER_FAILURE_FORMAT = "transfer requests failed: {count} documents"

TRANSFER_FAILURE_LINE = re.compile(
    r"transfer requests failed: (?P<count>\d+) documents"
)


class DownloadError(ValueError):
    """a product download answered with a non 2xx status: the error_type of its KO
    report. A network error keeps the class name of the requests exception.

    A ValueError, which the odata collector raised before it existed."""


@dataclasses.dataclass(frozen=True)
class DownloadedProduct:
    """the product a downloaded file comes from.

    Stamped as product_id and product_name on the backup reports of every file of
    the product: the members of an archive have other names than the archive, and
    the archive itself is deleted once unpacked, so without it a search on the
    product name finds no report.
    """

    product_id: str = ""

    product_name: str = ""


# collector classes need many attributes
# pylint: disable=R0902
@dataclasses.dataclass
class CollectorArgs:
    """Collector base arguments"""

    amqp_url: str = ""

    es_url: str = ""

    es_timeout: int = 120

    rawdata_config: str = ""

    rawdata_config_dir: str = ""

    force: bool = False

    working_directory: str = "/tmp"

    healthcheck_hostname: str = "0.0.0.0"

    healthcheck_port: int = 8080

    watch_period: int = 60

    force_message: bool = False

    es_retries: int = 3

    amqp_retries: int = 0

    credential_file: str = ""

    # where credentials are read from: file (credential_file) or vault
    credential_backend: str = "file"

    # seconds between two reads of the credentials, 0 reads them only at startup
    credential_refresh_period: int = 300

    vault: VaultArgs = None

    amqp_priority: int = 0

    # default publishing exchange for every configuration that does not name
    # one; empty means the maas-collector default (collect-exchange)
    amqp_exchange: str = ""

    replay: ReplayArgs = None

    healthcheck_timeout: int = None

    es_ignore_certs_verification: bool = False

    # where the configuration is read from: file (rawdata_config and
    # rawdata_config_dir) or opensearch (config_store)
    config_backend: str = "file"

    # seconds between two checks for a configuration change, 0 never checks
    config_refresh_period: int = 300

    config_store: ConfigStoreArgs = None

    # send OpenTelemetry traces and metrics, MAAS_TELEMETRY also enables it
    telemetry: bool = False


@dataclasses.dataclass
class FileCollectorConfiguration:
    """
    Configuration for data collection

    Args:
        model (Document): Document class implementation to store the
            extracted data.
        extractor (BaseExtractor): extractor instance.
        force_update (bool): overwrite existing data in database. Default to False, means error
            for duplicates
        id_field (str, list or callable): primary key, single field name or list
    """

    model: MAASRawDocument

    id_field: typing.Any

    extractor: extractor.base.BaseExtractor

    routing_key: str

    model_meta: dict

    force_update: bool = False

    file_pattern: str = None

    interface_name: str = ""

    interface_credentials: str = ""

    file_routing_key: str = ""

    # destination exchange for the messages this configuration emits. Empty
    # means the collector default (--amqp-exchange / AMQP_EXCHANGE), which is
    # itself collect-exchange unless set. This is what lets one collector
    # process ventilate its messages over several exchanges.
    exchange_name: str = ""

    # index of the collector journal entry of this configuration, so that a project
    # may keep its own journal. Empty: maas-collector-journal
    journal_index: str = ""

    no_probe: bool = False

    # False keeps the entry in the configuration but out of every collector run
    enabled: bool = True

    store_meta: list = None

    backup: CollectorBackupConfiguration = None

    backup_report_model: typing.Any = dataclasses.field(default=None, init=False)
    """model class storing the backup transfer reports of this configuration.

    Resolved by load_config from backup["report_model"], never read from the
    JSON directly: init=False makes a configuration file trying to set it fail
    loudly instead of quietly bypassing resolution.
    """

    backup_name: str = dataclasses.field(default="", init=False)
    """name of the named backup `backup` was resolved from, empty for an inline block.

    Resolved by load_config, never read from the JSON.
    """

    backup_credentials_entry: str = dataclasses.field(default="", init=False)
    """name of the credential entry holding the S3 keys of the backup, empty when
    there is none. Resolved by load_config, never read from the JSON."""

    backup_credentials: dict = dataclasses.field(
        default_factory=dict, init=False, metadata={"sensitive": True}
    )
    """S3 keys of the backup, copied from the credential entry by CredentialMixin.
    Kept out of `backup` so that the block can be logged; masked in the repr."""

    @cached_property
    def name(self) -> str:
        """get the document class name, useful for logs"""
        return f"{self.model_name}Configuration"

    @cached_property
    def model_name(self) -> str:
        """get the model name"""
        if isinstance(self.model, str):
            model_name = self.model
        elif self.model:
            model_name = self.model.__name__
        else:
            model_name = "NoneType"
        return model_name

    def __repr__(self):
        # Liste pour stocker les éléments de représentation
        repr_parts = []
        # Parcours de tous les champs définis dans la classe
        for field in dataclasses.fields(self):
            # Récupère la valeur du champ
            field_value = (
                "*******"  # Si le champ est marqué comme sensible, afficher "*******"
                if field.metadata.get(
                    "sensitive", False
                )  # Vérifie si le champ est sensible via les métadonnées
                else getattr(
                    self, field.name
                )  # Sinon, récupérer la valeur réelle du champ
            )

            # Ajouter la représentation du champ à la liste
            repr_parts.append(f"{field.name}={field_value!r}")

        # Retourne la représentation de l'objet sous forme de chaîne de caractères
        return f"{self.__class__.__name__}({', '.join(repr_parts)})"

    def get_id_func(self) -> typing.Callable[[dict], str]:
        """build a callable to generate a unique identifier for a data extract dict

        Raises:
            ValueError: if no parameter can determine how to generate an id

        Returns:
            typing.Callable[[dict], str]: callable that generate a unique identifier
        """
        func = None
        # create a unique identifier getter
        if isinstance(self.id_field, str):
            # single key value

            def get_id_from_extract(data_extract):
                if not self.id_field in data_extract:
                    raise ValueError(
                        f"Field '{self.id_field}' missing in {data_extract}"
                    )
                return data_extract[self.id_field]

            func = get_id_from_extract
        elif callable(self.id_field):
            # lambda or function
            func = self.id_field
        elif isinstance(self.id_field, Iterable):
            # composite key
            func = extractor.get_hash_func(*self.id_field)
        else:
            raise ValueError(
                f"Bad id_field value in {self.name}: {repr(self.id_field)}"
            )
        return func

    def filename_match(self, name: str) -> bool:
        """Check if a filename matches the configuration

        Args:
            name ([str]): name of a file

        Returns:
            bool: True if the file is ok to be processed by the configuration extractor
        """
        if self.file_pattern:
            return fnmatch.fnmatch(name, self.file_pattern)
        return False


@dataclasses.dataclass
class EntityStats:
    """dataclass for per entity statistics"""

    name: str

    inserts: int = 0

    updates: int = 0

    errors: int = 0

    last_ingest: str = None

    last_error: str = None


@dataclasses.dataclass
class CollectorStats:
    """dataclass for whole collector statistics"""

    entities: typing.Dict[str, EntityStats]


# collector has too many method because of the number of template methods
# pylint: disable=R0904
class FileCollector(CredentialMixin):
    """
    Collect files from local filesystem, also base class for other implementations
    like S3 or SFTP by providing methods and template methods to override.
    """

    CONFIG_CLASS = FileCollectorConfiguration

    LOOP_PRECISION_FACTOR = 10

    # publisher of the transfer requests of the archive, built on first use
    _transfer_requester = None
    # False for a collector that declares its topology itself, once it has
    # filtered its configurations
    DECLARES_TOPOLOGY_AT_SETUP: typing.ClassVar[bool] = True

    def __init__(self, args: CollectorArgs):
        self.args = args

        # collector configurations
        self.configs = []

        # interfaces of the disabled entries (enabled: false), which are not in configs
        self.disabled_interface_names: set[str] = set()

        # logger instance
        self.logger = logging.getLogger(self.__class__.__name__)

        # flag to tell setup() method has successfully been called
        self._initialized = False

        # flag to stop the calling loop_body() in run() method
        self.should_stop_loop = False

        # time the loop has start
        self.loop_start_time = None

        # path to a local error log containing the latest error report
        self.error_log = None

        # interface names whose replay exhausted its retries
        self.replay_failures: list[str] = []

        # backup label -> files that could not be backed up, in replay mode only
        self.backup_failures: dict[str, int] = {}

        # publisher of the transfer requests of the archive, built on first use
        self._transfer_requester = None

        self.stats = CollectorStats(entities={})

        # health check status: not very useful now except for rabbitmq state
        self.is_ok = True

        # health check instance containing flask app
        self._healthcheck = None

        # thread running the werkzeug server
        self._health_thread = None

        # deal with rabbitmq
        self._messenger: Messenger = Messenger(
            url=self.args.amqp_url,
            priority=self.args.amqp_priority,
            max_retries=self.args.amqp_retries,
            pipeline_name=self.__class__.__name__,
            exchange_name=self.args.amqp_exchange,
        )

        self._backup = None

        # span contexts of the files collected since the last on_ingest_success
        # or on_ingest_error, linked by the file message: an archive extracts
        # several files
        self._collect_span_contexts = []

        # action iterator reference so it can be found to be stopped
        self._action_iterator = None
        self.action_iterator_errors = []

        # configuration sources the configurations were built from
        self.config_sources: list[ConfigSource] = []

        # fingerprint of config_sources, None when they cannot change
        self._config_fingerprint = None

        # time.monotonic() of the last configuration check
        self._config_check_time: float = None

        # fingerprint of the last rejected configuration, not checked again
        self._rejected_config_fingerprint = None

        # True while the configuration checks fail, to log one traceback per outage
        self._config_check_failing = False

    @property
    def transfer_service(self) -> str:
        """service the transfer requests are published for: the one whose
        configuration the collector loads, empty without one"""
        config_store = self.args.config_store
        return (config_store.service if config_store else "") or ""

    @property
    def transfer_requester(self):
        """publisher of the transfer requests, built on first use. The archive code
        is imported here, so that a collector without any archive rule never loads
        it."""
        if self._transfer_requester is None:
            # pylint: disable=import-outside-toplevel
            from maas_collector.rawdata.transfer.amqp import (
                TransferPublisher,
                transfer_connection,
            )
            from maas_collector.rawdata.transfer.requester import TransferRequester

            self._transfer_requester = TransferRequester(
                TransferPublisher(lambda: transfer_connection(self.args.amqp_url)),
                self.transfer_service,
                self.args.replay,
            )
        return self._transfer_requester

    @property
    def transfer_failures(self) -> int:
        """documents whose transfer request was not sent, in replay mode"""
        if self._transfer_requester is None:
            return 0
        return self._transfer_requester.failures

    @cached_property
    def config_provider(self) -> ConfigProvider:
        """where the configuration is read from"""
        return build_config_provider(self.args)

    def get_configs(self, source: ConfigSource) -> list:
        """build the configurations of a configuration source, and register its
        models

        Args:
            source (ConfigSource): content of a configuration file

        Returns:
            list: configuration objects, none for a model-only or amqp-only source
        """
        return list(load_json_dict(source.content, self.CONFIG_CLASS, source.name))

    def load_config(self):
        """populate configuration for pattern matching and routing configuration"""
        self.configs.clear()
        self.disabled_interface_names = set()

        sources = self.config_provider.load()

        built = []

        for source in sources:
            for config in self.get_configs(source):
                built.append(config)

                if config.enabled:
                    self.configs.append(config)
                else:
                    self.logger.info("interface %s is disabled", config.interface_name)
                    self.disabled_interface_names.add(config.interface_name)

            self._messenger.load_config_dict(source.content, source.name)

        # resolve the backup names of every entry, enabled or not, before the report
        # models below read the resolved blocks
        definitions = backup_definitions(source.content for source in sources)

        for config in built:
            apply_named_backup(config, definitions)

        archived = [
            config.interface_name
            for config in self.configs
            if getattr(config, "archive_rule", None) is not None
        ]

        if archived and not self.transfer_service:
            raise ValueError(
                f"archive rules of {', '.join(sorted(archived))} need the collector's"
                " service: set CONFIG_SERVICE or --config-service"
            )

        self.config_sources = sources
        self._config_fingerprint = self.config_provider.fingerprint(sources)
        self._config_check_time = time.monotonic()

        # resolve model
        for config in self.configs:
            if isinstance(config.model, str) and config.model:
                if config.model:
                    self.logger.info("Resolving model class: %s", config.model)
                    config.model = get_model(config.model)
            else:
                self.logger.debug("No model declared in config %s", config)

        # resolve the model storing the backup reports, when a backup block asks
        # for them. Done here and not earlier because load_json registers models
        # after configurations, so a model declared in one file has to be visible
        # to a backup block declared in another.
        for config in self.configs:
            if not isinstance(config.backup, dict):
                continue

            report_model_name = config.backup.get("report_model")

            if not report_model_name:
                self.logger.debug(
                    "No backup report model declared in config %s:"
                    " backup reporting is off",
                    config.name,
                )
                continue

            self.logger.info(
                "Resolving backup report model class: %s", report_model_name
            )

            # get_model raises KeyError on an unknown name: failing at startup
            # like config.model does beats failing on the first backed up file
            config.backup_report_model = get_model(report_model_name)

        # handle optionnal credential source
        self.load_credentials()

    def validate_config(self, sources: list) -> None:
        """check what setup() requires of a new configuration beyond loading it.
        Overridden by collectors whose setup() needs more.

        Args:
            sources (list[ConfigSource]): the new configuration

        Raises:
            ConfigValidationError: when setup() would refuse it
        """

    def config_classes_for(self, meta: dict) -> list:
        """configuration classes a collector entry of a new configuration must build
        with before the collector restarts on it

        Args:
            meta (dict): collector entry

        Returns:
            list: configuration classes
        """
        return [self.CONFIG_CLASS]

    def check_config_changes(self):
        """read the configuration again once the refresh period has elapsed, and exit
        with CONFIG_CHANGED_EXIT_CODE when it changed, for the orchestrator to
        restart the collector on it.

        A failing read is logged and the collector keeps its configuration: it is
        retried at the next period. A new configuration the collector cannot load
        is logged and ignored until it changes again.

        Raises:
            SystemExit: with CONFIG_CHANGED_EXIT_CODE when the configuration changed
        """
        if (
            self._config_check_time is None
            or self._config_fingerprint is None
            or self.args.config_refresh_period <= 0
        ):
            return

        if time.monotonic() - self._config_check_time < self.args.config_refresh_period:
            return

        self._config_check_time = time.monotonic()

        try:
            sources = self.config_provider.load()

        # a failing configuration source shall not stop the collect
        # pylint: disable=W0703
        except Exception as error:
            if self._config_check_failing:
                self.logger.error(
                    "Cannot check the configuration, keeping the current one: %s",
                    error,
                )
            else:
                self.logger.exception(
                    "Cannot check the configuration, keeping the current one"
                )

            self._config_check_failing = True
            return

        if self._config_check_failing:
            self.logger.info("Configuration checked again")
            self._config_check_failing = False

        fingerprint = self.config_provider.fingerprint(sources)

        if fingerprint in (self._config_fingerprint, self._rejected_config_fingerprint):
            return

        try:
            validate_config_sources(sources, self.config_classes_for)
            self.validate_config(sources)
        except ConfigValidationError as error:
            self.logger.error("configuration change rejected: %s", error)
            self._rejected_config_fingerprint = fingerprint
            return

        self.logger.warning(
            "configuration changed: %s, restarting",
            describe_config_changes(self.config_sources, sources),
        )

        raise SystemExit(CONFIG_CHANGED_EXIT_CODE)

    def setup(self):
        """Connect to opensearch, load rawdata extraction configuration"""
        # the connection comes first: the opensearch configuration backend reads
        # through it. Connections are lazy, so the file backend opens nothing.
        self.logger.info(
            "Setup connection to opensearch to with %d max retries / timeout=%s",
            self.args.es_retries,
            self.args.es_timeout,
        )
        es_connections.create_connection(
            hosts=[self.args.es_url],
            retry_on_timeout=True,
            max_retries=self.args.es_retries,
            timeout=self.args.es_timeout,
            verify_certs=not self.args.es_ignore_certs_verification,
            ssl_show_warn=not self.args.es_ignore_certs_verification,
        )

        # load json configuration
        self.load_config()

        setup_telemetry(self, declare=self.DECLARES_TOPOLOGY_AT_SETUP)

        # connect signal to exit gracefully
        signal.signal(signal.SIGINT, self.exit_gracefully)
        signal.signal(signal.SIGTERM, self.exit_gracefully)

        self._initialized = True

    def teardown(self):
        """Template method to finalize the instance"""

    def get_configurations(
        self, filename: str
    ) -> typing.List[FileCollectorConfiguration]:
        """Get the FileCollectorConfiguration instances that can handle a file

        Args:
            path ([filename]): filename

        Returns:
            [typing.List[FileCollectorConfiguration]]: list of configuration that can extract
        """
        basename = os.path.basename(filename)
        return [config for config in self.configs if config.filename_match(basename)]

    def get_configuration_by_interface_name(
        self, interface_name: str
    ) -> FileCollectorConfiguration:
        """Get a configuration instance named interface_name

        Args:
            interface_name (str): interface name

        Returns:
            FileCollectorConfiguration: configuration
        """
        results = [
            config for config in self.configs if config.interface_name == interface_name
        ]

        if not results:
            return None

        if len(results) == 1:
            return results[0]

        raise ValueError(
            f"Configuration has many interfaces ({len(results)}) "
            f"with same name: {interface_name}"
        )

    def get_interface_names(self) -> list[str]:
        """Get the list of the interface name

        Returns:
            list[str]: interface names
        """
        names = [config.interface_name for config in self.configs]
        names.sort()
        return names

    def extract_from_file(
        self,
        path: str,
        config: FileCollectorConfiguration,
        force_update=False,
        report_name="",
        report_folder="",
        iter_callback=None,
        extra_fields: dict = None,
        product: DownloadedProduct = None,
    ) -> None:
        """collect raw data from file and write to raw data database

        product, for a downloaded file, is stamped on its backup reports.
        """
        # shortcut for logging
        document_class_name = config.model.__name__

        self.logger.debug("Extracting %s from %s", document_class_name, path)

        self.logger.info(
            "Extracting %s to ingest %s instances", path, document_class_name
        )

        if not document_class_name in self.stats.entities:
            # populate stats
            self.stats.entities[document_class_name] = EntityStats(document_class_name)

        # handle force update argument, default to configuration
        if self.args.force:
            force_update = self.args.force

        with collector_file_scope(self, config, path) as scope:
            # initialize action dictionnary generator
            self._action_iterator = ActionIterator(
                path,
                config,
                force_update=force_update,
                report_name=report_name,
                report_folder=report_folder,
                iter_callback=iter_callback,
                extra_fields=extra_fields,
            )

            self.action_iterator_errors = []

            # documents the archive is asked to transfer
            archive_rule = getattr(config, "archive_rule", None)
            indexed = []

            try:
                # feed parallel_bulk with action iterator
                for success, info in parallel_bulk(
                    es_connections.get_connection(),
                    self._action_iterator,
                    refresh=True,
                    raise_on_exception=False,
                    request_timeout=self.args.es_timeout,
                ):
                    self._healthcheck.tick()

                    if not success:
                        self.logger.error("Error pushing to database: %s", info)
                        self.on_document_error(path, config, info)
                        scope.count("error")
                        continue

                    document_id = info["index"]["_id"]

                    index = info["index"]["_index"]
                    result = info["index"]["result"]

                    if result == "created":
                        self.logger.info(
                            "Created %s %s from %s", document_class_name, document_id, path
                        )

                        self._messenger.handle_message(config, document_id, index)
                        if archive_rule is not None:
                            indexed.append((document_id, index))
                        if iter_callback:
                            self._action_iterator.execute_callback(
                                info["index"]["_index"], info["index"]["_id"]
                            )

                        self.on_document_insert(path, config, document_id)
                        scope.count("created")

                    elif result == "updated":
                        self.logger.info(
                            "Updated %s %s from %s", document_class_name, document_id, path
                        )

                        self._messenger.handle_message(config, document_id, index)

                        if archive_rule is not None:
                            indexed.append((document_id, index))

                        if iter_callback:
                            self._action_iterator.execute_callback(
                                info["index"]["_index"], info["index"]["_id"]
                            )

                        self.on_document_update(path, config, document_id)
                        scope.count("updated")

                    else:
                        self.logger.error("Unexpected result: %s", result)
            finally:
                if self.args.force_message and self._action_iterator.unmodified_ids:
                    # publish the untouched document identifier (hole filling)
                    self.logger.info(
                        "Notifiying %d unmodified documents from %s",
                        len(self._action_iterator.unmodified_ids),
                        path,
                    )

                    for document_id in self._action_iterator.unmodified_ids:
                        self._messenger.handle_message(config, document_id)

                for _ in self._action_iterator.unmodified_ids:
                    scope.count("unmodified")
                scope.document_count = self._action_iterator.document_count

                if archive_rule is not None:
                    # the transfer path only: the unchanged documents of a replay are
                    # requested here, never sent again as product messages
                    self.transfer_requester.documents_indexed(
                        config, indexed, self._action_iterator.unmodified_documents
                    )

                if self._action_iterator.document_count == 0:
                    self.logger.info("No data published to database from %s", path)
                else:
                    self.logger.info(
                        "%d documents published to database from %s",
                        self._action_iterator.document_count,
                        path,
                    )

                # Should we backup all ?
                if config.backup:
                    self.backup_and_report(
                        config, path, report_name, report_folder, product=product
                    )

                self.action_iterator_errors = self._action_iterator.action_iterator_errors
                self._action_iterator = None

    def is_incomplete(self, batch: list) -> bool:
        """True when the reports of one file show it was not backed up, with an OK
        report, to every destination of the backup

        Args:
            batch (list[BackupReport]): reports of the file
        """
        return len(batch) != len(self._backup.destinations) or any(
            report.status != OK for report in batch
        )

    def count_backup_failure(self, config) -> None:
        """count a file that could not be backed up, under the name of its backup

        Args:
            config (FileCollectorConfiguration): ingestion config
        """
        label = config.backup_name or "(inline)"

        self.backup_failures[label] = self.backup_failures.get(label, 0) + 1

    def backup_failure_line(self) -> str:
        """the last line of a replay that exits with BACKUP_FAILED_EXIT_CODE

        Returns:
            str: BACKUP_FAILURE_FORMAT with the number of files and the sorted names
                of the backups
        """
        return BACKUP_FAILURE_FORMAT.format(
            count=sum(self.backup_failures.values()),
            backup=", ".join(sorted(self.backup_failures)),
        )

    def build_backup_block(self, config) -> dict:
        """the block of the backup object: a copy of the backup of the configuration
        with the name of the backup and the S3 keys of its credential entry

        Args:
            config (FileCollectorConfiguration): ingestion config

        Raises:
            ValueError: the backup names a credential entry and either key is
                missing, so that an upload never falls back on the ambient
                credentials of the container

        Returns:
            dict: the block, for instanciate_collector_backup
        """
        block = copy.deepcopy(config.backup)

        block["backup_name"] = config.backup_name

        block.update(config.backup_credentials)

        if config.backup_credentials_entry:
            for field in SECRET_FIELDS:
                if not block.get(field):
                    raise ValueError(
                        f"credential entry {config.backup_credentials_entry} of"
                        f" backup {config.backup_name or '(inline)'} has no {field}"
                    )

        return block

    def backup_and_report(
        self,
        config,
        path: str,
        report_name: str = "",
        report_folder: str = "",
        product: DownloadedProduct = None,
    ) -> None:
        """backup an ingested file and store one report per transfer.

        Called from the finally block of extract_from_file, so it must never raise:
        an exception here would replace the exception the ingestion is already
        unwinding with, and would leave self._action_iterator dangling for the
        next file.

        Args:
            config (FileCollectorConfiguration): ingestion config
            path (str): local path of the ingested file
            report_name (str): name of the ingested file
            report_folder (str): folder of the ingested file
            product (DownloadedProduct, optional): the product the file was
                downloaded from, stamped on every report
        """
        reports = []

        # the file, or its sidecar, was not backed up to every destination
        failed = False

        try:
            self._backup = instanciate_collector_backup(self.build_backup_block(config))

            batch = self._backup.backup_file(config, path)
            reports.extend(batch)
            failed = self.is_incomplete(batch)

            # handle meta
            if IngestionMeta.has_meta_file(path):
                batch = self._backup.backup_file(
                    config, IngestionMeta.get_meta_path(path)
                )
                reports.extend(batch)
                failed = failed or self.is_incomplete(batch)

        # catch broad exception to not break the ingestion loop
        # pylint: disable=W0703
        except Exception as error:
            failed = True
            self.logger.error("Cannot backup %s", path)
            self.logger.exception(error)
        # pylint: enable=W0703

        if failed and self.args.replay:
            self.count_backup_failure(config)

        if not reports or config.backup_report_model is None:
            return

        if product is not None:
            for report in reports:
                report.product_id = product.product_id
                report.product_name = product.product_name

        self.write_backup_reports(config, reports, report_name, report_folder, path)

    def write_backup_reports(
        self,
        config,
        reports: list,
        report_name: str = "",
        report_folder: str = "",
        path: str = "",
    ) -> None:
        """store reports in the backup report model of config; never raises

        Args:
            config (FileCollectorConfiguration): ingestion config, with a
                backup_report_model
            reports (list[BackupReport]): the reports
            report_name (str): name of the ingested file
            report_folder (str): folder of the ingested file
            path (str): what the error log names
        """
        try:
            BackupReportWriter(config.backup_report_model).write(
                reports, report_name=report_name, report_folder=report_folder
            )

        # catch broad exception: failing to report is not failing to ingest
        # pylint: disable=W0703
        except Exception as error:
            self.logger.error(
                "Cannot store %d backup report(s) of %s", len(reports), path
            )
            self.logger.exception(error)
        # pylint: enable=W0703

    def report_failed_download(
        self,
        configs: list,
        product: DownloadedProduct,
        error: BaseException,
        start_time: datetime.datetime,
    ) -> None:
        """store a KO report for a product that could not be downloaded; never raises

        A file that is never downloaded is never backed up, and before this only the
        logs said so. Like a failed transfer of the download manager, it becomes one
        KO report per destination, for each configuration that would have backed the
        product up and stores its reports: destination_path stays empty, as nothing
        was written. A configuration without backup or without report_model gets
        none.

        The backup is built without its credential entry: nothing is sent, so a
        failed download is reported even when the keys are missing.

        Args:
            configs (list[FileCollectorConfiguration]): the configurations that
                match the product name
            product (DownloadedProduct): the product
            error (BaseException): why the download failed
            start_time (datetime.datetime): when the download started
        """
        end_time = datetime.datetime.now(tz=datetime.UTC)

        for config in configs:
            if (
                not isinstance(config.backup, dict)
                or config.backup_report_model is None
            ):
                continue

            try:
                block = copy.deepcopy(config.backup)
                block["backup_name"] = config.backup_name

                backup = instanciate_collector_backup(block)

                reports = []

                for destination in backup.destinations:
                    report = backup.new_report(
                        config, product.product_name, destination, ""
                    )
                    report.source_path = ""
                    report.product_id = product.product_id
                    report.product_name = product.product_name
                    report.start_time = start_time
                    report.end_time = end_time
                    report.duration = (end_time - start_time).total_seconds()
                    report.status = "KO"
                    report.error_type = type(error).__name__
                    report.details = str(error)[: BackupReport.DETAILS_MAX_LENGTH]
                    reports.append(report)

            # catch broad exception: failing to report is not failing to download,
            # and the download error is what the caller raises next
            # pylint: disable=W0703
            except Exception as report_error:
                self.logger.error(
                    "Cannot report the failed download of %s for %s",
                    product.product_name,
                    config.interface_name,
                )
                self.logger.exception(report_error)
                continue
            # pylint: enable=W0703

            self.write_backup_reports(
                config,
                reports,
                report_name=product.product_name,
                path=product.product_name,
            )

    def ingest(
        self,
        path: str,
        configs: typing.List[FileCollectorConfiguration] = None,
        force_update=False,
        report_folder=None,
    ) -> None:
        """Ingest a file or a directory

        Child classes can download files before calling super().ingest(path) with a local path

        Args:
            path ([str]): local file or directory.
        """
        if os.path.isfile(path):
            self.logger.debug("Ingest single file %s", path)
            path_list = [path]

        elif os.path.isdir(path):
            # build path list omitting hidden files and error logs
            path_list = [
                os.path.join(path, entry)
                for entry in os.listdir(path)
                if not (entry.startswith(".") or entry.endswith(".err.log"))
            ]
            if not path_list:
                self.logger.error("%s: empty directory", path)
                return
            self.logger.debug(
                "Ingest directory %s with %d entries", path, len(path_list)
            )
        else:
            raise ValueError(
                f"path to ingest is neither a file path or a directory path: {path}"
            )

        errors = []

        # process files
        for path_entry in path_list:
            if self.should_stop_loop:
                break

            report_name = os.path.basename(path_entry)

            if report_folder is None:
                report_folder = os.path.abspath(os.path.dirname(path_entry))

            if configs is None:
                found_configs = self.get_configurations(report_name)
            else:
                found_configs = configs

            if not found_configs:
                self.logger.debug(
                    "Unknown file type : no file pattern matches path: %s", path_entry
                )
                continue

            for config in found_configs:
                try:
                    self.extract_from_file(
                        path_entry,
                        config,
                        force_update,
                        report_name=report_name,
                        report_folder=report_folder,
                    )

                    self.on_ingest_success(path_entry, config)

                    if len(self.action_iterator_errors) > 0:
                        raise ValueError("\n".join(self.action_iterator_errors))

                # catch broad exception to not break the loop
                # pylint: disable=W0703
                except Exception as error:
                    self.logger.error(
                        "Error extracting from %s with %s", path_entry, config.name
                    )
                    self.logger.exception(error)
                    error_traceback = traceback.format_exc()
                    errors.append((path_entry, config, error, error_traceback))

                    self.on_ingest_error(path_entry, config, error)

        if not self.should_stop_loop:
            self.on_ingest_finish(path, errors)

    def build_healthcheck(self) -> health.ServiceHealthCheck:
        """Factory function to create an ServiceHealthCheck service to be used by the collector

        Returns:
            health.ServiceHealthCheck: HealthCheck service to be used by the collector
        """
        return health.ServiceHealthCheck(self, self.args.healthcheck_timeout)

    def start_healthcheck(self):
        """create healthcheck object and start the healthcheck server thread"""
        self._healthcheck = self.build_healthcheck()
        self._healthcheck.tick()

        self._health_thread = ServerThread(
            self._healthcheck.app,
            self.args.healthcheck_hostname,
            self.args.healthcheck_port,
        )
        self._health_thread.start()

    def stop_healthcheck(self):
        """stop the healthcheck server thread"""
        self._health_thread.shutdown()
        self._health_thread.join()

    def run(self, path_list: typing.List[str]) -> None:
        """ingest a list of path periodically. entry point for CLI collectors.

        Args:
            path ([str]): path to watch. Can be directory of filename.
            watch_period (int, optional): call time period in seconds. Defaults to 60.
                Zero value runs the loop only once.
        """
        self.logger.info("Starting collector")

        self.start_healthcheck()

        try:
            while not self.should_stop_loop:
                self.loop_start_time = time.time()
                self._healthcheck.tick()

                # pick up rotated credentials. Not in on_loop_start so overrides
                # cannot skip it
                self.refresh_credentials()

                # publish again the transfer requests the broker refused
                if self._transfer_requester is not None:
                    self._transfer_requester.retry_pending()

                # restart on a new configuration, between two loops. Not in
                # on_loop_start so overrides cannot skip it
                self.check_config_changes()

                # measured from on_loop_start to on_loop_end, even on error
                iteration_start = time.perf_counter()
                try:
                    # call template method
                    self.on_loop_start()

                    # do the job
                    self.loop_body(path_list)

                    self.post_loop()

                    # flush remaining message chunks
                    self._flush_message_groups()

                    # close message bus connection
                    self._messenger.close()

                    # call template method
                    self.on_loop_end()
                finally:
                    metrics.COLLECTOR_LOOP_DURATION.record(
                        time.perf_counter() - iteration_start,
                        {"collector_type": type(self).__name__},
                    )

                # one-shot run with zero period
                if self.should_stop_loop or self.args.watch_period == 0:
                    self.logger.info("Exiting")
                    break

                # calculate sleep time
                end_time = time.time()

                delta = end_time - self.loop_start_time

                if self.args.watch_period > delta:
                    self.logger.debug(self.stats)

                    sleep_time = self.args.watch_period - delta

                    self.logger.info("Loop finished. Sleeping %fs", sleep_time)

                    # sleep by small step to answer rather quickly to signal shutdown
                    for _ in range(round(sleep_time) * self.LOOP_PRECISION_FACTOR):
                        if self.should_stop_loop:
                            break
                        time.sleep(1 / self.LOOP_PRECISION_FACTOR)
                else:
                    self.logger.info(
                        "Loop took too much time: total %.2f / exceed %.2f seconds.",
                        delta,
                        delta - self.args.watch_period,
                    )

        finally:
            # in case some message remains in cache, typically when errors happen
            self.stop_healthcheck()
            self.logger.info("Exiting run()")
            self.logger.debug(self.stats)
            try:
                self._flush_message_groups()
            finally:
                telemetry.shutdown()

    def create_report(self, path: str, errors):
        """write an ingestion error report

        Args:
            path ([str]): report path
            errors ([list]): list of tuples (path_entry, config, error)
        """
        entry_dict = {}
        for path_entry, config, error, error_traceback in errors:
            if not path_entry in entry_dict:
                entry_dict[path_entry] = []
            entry_dict[path_entry].append((config, error, error_traceback))

        for path_entry, log_tuple in entry_dict.items():
            self.error_log = f"{path_entry}.{int(time.time())}.err.log"

            with open(self.error_log, "w", encoding="UTF-8") as report_file:
                report_file.writelines(
                    [f"{path}{os.linesep}{os.linesep}", f"==={os.linesep}{os.linesep}"]
                    + [
                        f"{config.name}: {path_entry}{os.linesep}{error}{os.linesep}{os.linesep}"
                        + f"{error_traceback}{os.linesep}{os.linesep}"
                        for config, error, error_traceback in log_tuple
                    ]
                    + [f"==={os.linesep}"]
                )
            self.logger.info("Error report written to %s", self.error_log)

    def on_ingest_success(self, path: str, config):
        """emit message whit RK file.* if file_routing_key setted in config

        Args:
            path (str): the file path
            config (_type_): the collector config
        """
        links = _unique_contexts(self._collect_span_contexts)
        self._collect_span_contexts.clear()

        if config.file_routing_key:
            options = {"links": links} if links else {}
            # outside the file scope: the message names its origin itself
            with telemetry.baggage(
                {semconv.ATTR_ORIGIN_INTERFACE: node_name(config)}
            ):
                self._messenger.send_to_queue(
                    config.file_routing_key,
                    MAASMessage(
                        document_class=config.model_name,
                        document_ids=[os.path.basename(path)],
                        pipeline=[self.__class__.__name__],
                    ),
                    **options,
                )

    def on_ingest_error(self, path: str, config, error):
        """Template method: overrides call it, it forgets the collected files"""
        self._collect_span_contexts.clear()

    def on_ingest_finish(self, path: str, errors):
        """Post-ingestion callback for the whole file"""
        if errors:
            error_log = f"{path}{time.time()}.err.log"
            self.create_report(error_log, errors)

    # template callbacks do not use all arguments
    # pylint: disable=W0613

    def on_document_insert(
        self, path: str, config: FileCollectorConfiguration, document_id: str
    ):
        """Post-insert callback"""
        stats = self.entity_stats(config)
        stats.inserts += 1
        stats.last_ingest = datetime.datetime.now(tz=datetime.UTC)

    def on_document_update(
        self, path: str, config: FileCollectorConfiguration, document_id: str
    ):
        """Post-update callback"""
        stats = self.entity_stats(config)
        stats.updates += 1
        stats.last_ingest = datetime.datetime.now(tz=datetime.UTC)

    def on_document_error(
        self,
        path: str,
        config: FileCollectorConfiguration,
        info: dict,
    ):
        """Post-error callback"""
        stats = self.entity_stats(config)
        stats.errors += 1
        stats.last_error = datetime.datetime.now(tz=datetime.UTC)

    def entity_stats(self, config: FileCollectorConfiguration):
        """Get the EntityStats instance for a FileCollectorConfiguration"""
        return self.stats.entities[config.model.__name__]

    @staticmethod
    def get_date_dirname(dirdatetime: datetime.datetime = None):
        """build a sub path from a datetime object.

        Args:
            dirdatetime (datetime.datetime, optional): Date to generate the path from.
            Defaults to now if None.

        Returns:
            [type]: sub path
        """
        if dirdatetime is None:
            dirdatetime = datetime.now(tz=UTC)

        return os.path.join(
            f"{dirdatetime.year:04d}",
            f"{dirdatetime.month:02d}",
            f"{dirdatetime.day:02d}",
        )

    def on_loop_start(self):
        """Template method called at loop start"""

    def on_loop_end(self):
        """Template method called at loop end"""

    def loop_body(self, path_list: typing.List[str]):
        """iterate over path list and ingest items

        Args:
            path_list (typing.List[str]): a list of file path
        """
        for path in path_list:
            if self.should_stop_loop:
                break

            self._healthcheck.tick()

            try:
                self.ingest(path)

            # catch broad exception to not break the loop
            # pylint: disable=W0703
            except Exception as error:
                # won't break
                self.logger.error("Cannot ingest from %s", path)
                self.logger.exception(error)

    def exit_gracefully(self, signum, frame):
        """callback for SIGINT and SIGTERM

        Args:
            signum ([int]): Signal number
            frame ([frame]): bytecode frame
        """
        self.logger.info("Caught signal %s", signum)

        self.logger.info("Telling loop and ingestion to stop")

        self.should_stop_loop = True

        if self._action_iterator:
            self.logger.info("Stopping ES action iterator")

            self._action_iterator.stop()

        self._flush_message_groups()

    def _flush_message_groups(self):
        """clear the document identifier cache hold in the Messenger instance"""
        self._messenger.flush_message_groups()

    def post_loop(self):
        """
        Post ingestion loop execution, resilient to any error so next loop could
        encounter better conditions if any failure
        """
        callables = [self._flush_message_groups]

        if self._backup:
            callables.append(self._backup.close)

        if self._transfer_requester is not None:
            callables.append(self._transfer_requester.close)

        for post_loop_callable in callables:
            try:
                post_loop_callable()

            # catch broad exception to not break the loop
            # pylint: disable=W0703
            except Exception as exception:
                self.logger.error(
                    "Failed to execute post loop callable: %s due to %s",
                    post_loop_callable.__name__,
                    exception,
                )
                self.logger.exception(exception)
            # pylint: enable=W0703
        gc.collect()

    def get_pending_document_count(self) -> int:
        return len(self._messenger)

    @classmethod
    def probe(cls, config, probe_data):
        """Default probe: returns a negative result

        Args:
            config: configuration
            probe_data: data to fill
        """
        probe_data.status = "KO"
        probe_data.details = (
            f"Probing {config.interface_name} "
            f"({cls.__name__}) is not yet implemented"
        )
        probe_data.status_code = -1

    @classmethod
    def attributs_url(cls):
        return []

    @classmethod
    def document(cls, config: FileCollectorConfiguration):
        information = {
            "__documentation__": "Only used on manual operation",
            "maas_collector": cls.__name__,
            "maas_collector_config": config.__class__.__name__,
            "maas_interface_name": config.interface_name,
            "maas_interface_model": config.model,
            "protocol": "Filesystem",
        }

        attributs_url = cls.attributs_url()
        for attribut_url in attributs_url:
            url = getattr(config, attribut_url, None)
            if url:

                parsed_url = urlparse(url)

                hostname = parsed_url.netloc

                # Résoudre les adresses IP
                information[attribut_url] = url
                url_ip_field_name = f"{attribut_url}_ip"

                # bypass kube svc
                if hostname.endswith(".svc.cluster.local"):
                    information[url_ip_field_name] = "Internal services"
                    continue

                information[url_ip_field_name] = "Faile to retrieve this"

                try:
                    host_info = socket.gethostbyname_ex(hostname)
                    ip_addresses = host_info[2]
                    information[url_ip_field_name] = ip_addresses
                except socket.error as err:
                    print(f"Erreur lors de la résolution des adresses IP : {err}")

        return information
