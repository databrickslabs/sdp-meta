"""DataflowPipeline provide generic code using dataflowspec."""
import json
import logging
from functools import wraps
from typing import Callable, Optional
import ast
from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql.functions import expr, struct
from pyspark.sql.types import StructType, StructField
from databricks.labs.sdp_meta.dataflow_spec import (
    BronzeDataflowSpec,
    DataflowSpecUtils,
    SilverDataflowSpec,
)
from databricks.labs.sdp_meta.pipeline_writers import AppendFlowWriter, DLTSinkWriter
from databricks.labs.sdp_meta.__about__ import __version__
from databricks.labs.sdp_meta.pipeline_readers import PipelineReaders
from databricks.labs.sdp_meta.quality.fields import DQX_DIAGNOSTIC_COLUMNS, annotates_dqx
from databricks.labs.sdp_meta.quality.projection import select_silver_columns
from databricks.labs.sdp_meta.quality.targets import target_identity

logger = logging.getLogger('databricks.labs.sdp_meta')
logger.setLevel(logging.INFO)


class DataflowPipeline:
    """This class uses dataflowSpec to launch Lakeflow Spark Declarative Pipelines.

    Raises:
        Exception: "Dataflow not supported!"

    Returns:
        [type]: [description]
    """

    def __init__(self, spark, dataflow_spec, view_name, view_name_quarantine=None,
                 custom_transform_func: Optional[Callable] = None,
                 next_snapshot_and_version: Optional[Callable] = None):
        """Initialize Constructor."""
        logger.info(
            f"""dataflowSpec={dataflow_spec} ,
                view_name={view_name},
                view_name_quarantine={view_name_quarantine}"""
        )
        if isinstance(dataflow_spec, BronzeDataflowSpec) or isinstance(dataflow_spec, SilverDataflowSpec):
            self.__initialize_dataflow_pipeline(
                spark, dataflow_spec, view_name, view_name_quarantine, custom_transform_func, next_snapshot_and_version
            )
        else:
            raise Exception("Dataflow not supported!")

    # Type-safe helper methods for dictionary access
    def _safe_dict_access(self, dict_obj, key, default=None):
        """Safely access dictionary-like objects with proper type casting."""
        if dict_obj is None:
            return default
        dict_data = dict(dict_obj) if hasattr(dict_obj, '__iter__') else dict_obj
        return dict_data.get(key, default)

    def _safe_dict_get_item(self, dict_obj, key):
        """Safely get item from dictionary-like objects with proper type casting."""
        if dict_obj is None:
            raise KeyError(f"Dictionary is None, cannot access key: {key}")
        dict_data = dict(dict_obj) if hasattr(dict_obj, '__iter__') else dict_obj
        return dict_data[key]

    def _get_dict_as_dict(self, dict_obj):
        """Convert map-type objects to proper dictionaries."""
        if dict_obj is None:
            return {}
        return dict(dict_obj) if hasattr(dict_obj, '__iter__') else dict_obj

    def _get_source_details(self):
        """Get source details as a proper dictionary."""
        return self._get_dict_as_dict(self.dataflowSpec.sourceDetails)

    def _get_target_details(self):
        """Get target details as a proper dictionary."""
        return self._get_dict_as_dict(self.dataflowSpec.targetDetails)

    def _get_quarantine_target_details(self):
        """Get quarantine target details as a proper dictionary."""
        if hasattr(self.dataflowSpec, 'quarantineTargetDetails'):
            return self._get_dict_as_dict(self.dataflowSpec.quarantineTargetDetails)
        return {}

    def _get_reader_config_options(self):
        """Get reader config options as a proper dictionary."""
        return self._get_dict_as_dict(self.dataflowSpec.readerConfigOptions)

    def _get_table_properties(self):
        """Get table properties as a proper dictionary."""
        return self._get_dict_as_dict(self.dataflowSpec.tableProperties)

    def __initialize_dataflow_pipeline(
        self, spark, dataflow_spec, view_name, view_name_quarantine, custom_transform_func: Callable,
        next_snapshot_and_version: Callable
    ):
        """Initialize dataflow pipeline state."""
        self.spark = spark
        uc_enabled_str = spark.conf.get("spark.databricks.unityCatalog.enabled", "False")
        spark.conf.set("databrickslab.sdp-meta.version", f"{__version__}")
        uc_enabled_str = uc_enabled_str.lower()
        self.uc_enabled = True if uc_enabled_str == "true" else False
        self.dpm_enabled = self._is_dpm_enabled(spark)
        self.is_legacy_publishing_mode = not self.dpm_enabled
        if self.is_legacy_publishing_mode:
            logger.info(
                "Pipeline is using legacy publishing mode. "
                "Table names will be unqualified to comply with LIVE schema restrictions.",
            )
        self.dataflowSpec = dataflow_spec
        self.view_name = view_name
        if view_name_quarantine:
            self.view_name_quarantine = view_name_quarantine
        self.custom_transform_func = custom_transform_func
        if dataflow_spec.cdcApplyChanges:
            self.cdcApplyChanges = DataflowSpecUtils.get_cdc_apply_changes(self.dataflowSpec.cdcApplyChanges)
        else:
            self.cdcApplyChanges = None
        # Multi-source AUTO CDC (issue #294). Parse the group once at init
        # so downstream read/write paths get a typed CDCApplyChangesFlowGroup
        # rather than a JSON string. We use ``getattr`` defensively because
        # older dataflowspec rows (pre-issue-#294) deserialize without this
        # field via ``populate_additional_df_cols``, but a hand-built spec
        # object in a unit test could legitimately omit the attribute.
        if getattr(dataflow_spec, "cdcApplyChangesFlows", None):
            # Mutual exclusion is mirrored by onboarding pre-flight; this
            # second check catches programmatic spec construction that
            # bypasses onboarding (e.g. tests, custom pipelines).
            if dataflow_spec.cdcApplyChanges:
                raise Exception(
                    f"Both cdcApplyChanges and cdcApplyChangesFlows are set "
                    f"on dataFlowId={dataflow_spec.dataFlowId}; use one or "
                    f"the other."
                )
            self.cdcApplyChangesFlows = DataflowSpecUtils.get_cdc_apply_changes_flows(
                dataflow_spec.cdcApplyChangesFlows
            )
            if self._has_quarantine_expectations():
                raise ValueError(
                    "cdcApplyChangesFlows does not support "
                    "expect_or_quarantine expectations. Use expect, "
                    "expect_or_drop, or expect_or_fail instead."
                )
        else:
            self.cdcApplyChangesFlows = None
        if dataflow_spec.appendFlows:
            self.appendFlows = DataflowSpecUtils.get_append_flows(dataflow_spec.appendFlows)
        else:
            self.appendFlows = None
        if dataflow_spec.applyChangesFromSnapshot:
            self.applyChangesFromSnapshot = DataflowSpecUtils.get_apply_changes_from_snapshot(
                self.dataflowSpec.applyChangesFromSnapshot
            )
        if isinstance(dataflow_spec, BronzeDataflowSpec):
            if dataflow_spec.schema is not None:
                self.schema_json = json.loads(dataflow_spec.schema)
            else:
                self.schema_json = None
        elif isinstance(dataflow_spec, SilverDataflowSpec):
            self.schema_json = None
        self.next_snapshot_and_version = None
        self.next_snapshot_and_version = next_snapshot_and_version
        self.next_snapshot_and_version_from_source_view = False
        if self.dataflowSpec.sourceDetails and self.dataflowSpec.sourceDetails.get("snapshot_format", None):
            self.snapshot_source_format = self.dataflowSpec.sourceDetails["snapshot_format"]
        else:
            self.snapshot_source_format = None
        self.silver_schema = None

    def table_has_expectations(self):
        """Table has expectations check."""
        return self.dataflowSpec.dataQualityExpectations is not None

    def _get_row_filter(self):
        """Return rowFilter when UC is enabled — row filters are a UC-only feature.

        Returns:
            str | None: The row filter SQL clause, or None if not set or UC is disabled.
        """
        if not self.uc_enabled:
            return None
        return getattr(self.dataflowSpec, "rowFilter", None)

    def _get_quarantine_row_filter(self):
        """Return quarantineRowFilter when UC is enabled — UC-only feature.

        The quarantine table holds rows that failed DQE expectations. Without
        a filter the quarantine becomes a PII-bypass channel for restricted
        main-table data; with the same filter as the main table ops loses
        visibility into rejected rows. Operators must therefore opt in
        explicitly via `bronze_quarantine_row_filter` /
        `silver_quarantine_row_filter` in the onboarding spec, choosing the
        right policy for their deployment (e.g. a looser filter that grants
        the ops group full visibility while still hiding PII from end users).

        Returns:
            str | None: The quarantine row filter SQL clause, or None if not
                set or UC is disabled.
        """
        if not self.uc_enabled:
            return None
        return getattr(self.dataflowSpec, "quarantineRowFilter", None)

    def is_create_view(self):
        """Determine if a view should be created based on source details and snapshot configuration.

        Returns:
            bool: True if a view should be created, False otherwise.
        """
        # if sourceDetails is provided and snapshot_format is delta, then create a view
        # if a snapshot spec uses next_snapshot_and_version, then do not create a view
        # otherwise create a view
        if (self.dataflowSpec.sourceDetails and self.dataflowSpec.sourceDetails.get("snapshot_format") == "delta"):
            self.next_snapshot_and_version_from_source_view = True
            return True
        source_format = getattr(self.dataflowSpec, "sourceFormat", None)
        if (
            self.next_snapshot_and_version
            and isinstance(source_format, str)
            and source_format.lower() == "snapshot"
        ):
            return False
        return True

    def read(self):
        """Read DLT."""
        logger.info("In read function")
        # When the spec uses multi-source CDC (cdcApplyChangesFlows), the
        # primary view is irrelevant — every CDC flow has its own view
        # built by ``read_cdc_flows``. We skip the primary
        # ``dp.temporary_view`` to avoid declaring an unused view, but
        # still register the per-flow views below. Append flows on the
        # same spec are still honoured (they're orthogonal to CDC flows).
        if self.cdcApplyChangesFlows:
            self.read_cdc_flows()
            if self.appendFlows:
                self.read_append_flows()
            return
        if isinstance(self.dataflowSpec, BronzeDataflowSpec) and self.is_create_view():
            dp.temporary_view(
                self.read_bronze,
                name=self.view_name,
                comment=f"input dataset view for {self.view_name}",
            )
        elif isinstance(self.dataflowSpec, SilverDataflowSpec) and self.is_create_view():
            dp.temporary_view(
                self.read_silver,
                name=self.view_name,
                comment=f"input dataset view for {self.view_name}",
            )
        else:
            if not self.next_snapshot_and_version:
                raise Exception("Dataflow read not supported for {}".format(type(self.dataflowSpec)))
        if self.appendFlows:
            self.read_append_flows()

    def read_append_flows(self):
        if self.dataflowSpec.appendFlows:
            append_flows_schema_map = self.dataflowSpec.appendFlowsSchemas
            for append_flow in self.appendFlows:
                flow_schema = None
                if append_flows_schema_map:
                    flow_schema = append_flows_schema_map.get(append_flow.name)
                pipeline_reader = PipelineReaders(
                    self.spark,
                    append_flow.source_format,
                    append_flow.source_details,
                    append_flow.reader_options,
                    json.loads(flow_schema) if flow_schema else None
                )
                if append_flow.source_format == "cloudFiles":
                    reader = pipeline_reader.read_dlt_cloud_files
                elif append_flow.source_format == "delta":
                    reader = pipeline_reader.read_dlt_delta
                elif append_flow.source_format == "eventhub" or append_flow.source_format == "kafka":
                    reader = pipeline_reader.read_kafka
                else:
                    continue
                dp.temporary_view(
                    self._append_flow_view_factory(reader),
                    name=f"{append_flow.name}_view",
                    comment=(
                        f"append flow input dataset view for "
                        f"{append_flow.name}_view"
                    ),
                )
        else:
            raise Exception(f"Append Flows not found for dataflowSpec={self.dataflowSpec}")

    def _append_flow_view_factory(self, reader):
        """Apply the parent flow's custom transform to an append source."""
        @wraps(reader)
        def transformed_reader():
            return self.apply_custom_transform_fun(reader())

        return transformed_reader

    def read_cdc_flows(self):
        """Create a DLT temporary view per CDC flow (issue #294).

        Each flow becomes ``{flow.name}_cdc_view``. We use the same
        ``PipelineReaders`` dispatcher as append flows so per-flow source
        formats (cloudFiles / delta / kafka / eventhub) behave identically.
        Per-flow ``select_exp`` runs as ``selectExpr(*flow.select_exp)``
        and per-flow ``where_clause`` runs as a chain of ``.where(...)``
        calls — the same normalization shape silver dataflows use today,
        but pinned per source so each flow can normalize its own schema
        into the shared target shape before the merge.

        For bronze, per-flow source schemas are looked up in
        ``dataflowSpec.cdcApplyChangesFlowsSchemas`` (mirrors
        ``appendFlowsSchemas`` and is keyed by ``flow.name``). Silver has
        no per-flow schema map because silver flows always read Delta
        upstream where schema is inferred.

        The user's ``custom_transform_func`` is applied to each flow's
        view, consistent with how primary reads and append flows are
        treated, so per-source transformations stay composable.
        """
        if not self.cdcApplyChangesFlows:
            return
        is_bronze = isinstance(self.dataflowSpec, BronzeDataflowSpec)
        schemas_map = (
            self.dataflowSpec.cdcApplyChangesFlowsSchemas if is_bronze else None
        )
        for flow in self.cdcApplyChangesFlows.flows:
            flow_schema_json = None
            if schemas_map and schemas_map.get(flow.name):
                flow_schema_json = json.loads(schemas_map[flow.name])

            pipeline_reader = PipelineReaders(
                self.spark,
                flow.source_format,
                flow.source_details,
                flow.reader_options or {},
                flow_schema_json,
            )
            sf = flow.source_format.lower()
            if sf == "cloudfiles":
                base_reader = pipeline_reader.read_dlt_cloud_files
            elif sf == "delta":
                base_reader = pipeline_reader.read_dlt_delta
            elif sf in ("kafka", "eventhub"):
                base_reader = pipeline_reader.read_kafka
            else:
                # Should be unreachable — onboarding pre-flight rejects
                # other formats. Surface a clear runtime error rather than
                # an opaque AttributeError if a stale spec snuck through.
                raise Exception(
                    f"cdcApplyChangesFlows.flows[{flow.name}].source_format"
                    f"={flow.source_format!r} is not supported by the "
                    f"runtime; allowed: cloudFiles, delta, kafka, eventhub"
                )

            def _make_view_factory(reader=base_reader, f=flow):
                # Per-flow factory closure. Capturing ``reader`` and ``f``
                # as default args pins each closure to its own flow — the
                # late-binding bug of capturing the loop variable would
                # otherwise have every closure read the LAST flow.
                def _view_factory():
                    df = reader()
                    if f.select_exp:
                        df = df.selectExpr(*f.select_exp)
                    if f.where_clause:
                        for clause in f.where_clause:
                            df = df.where(clause)
                    return self.apply_custom_transform_fun(df)
                return _view_factory

            dp.temporary_view(
                _make_view_factory(),
                name=f"{flow.name}_cdc_view",
                comment=f"cdc flow input view for {flow.name}",
            )

    def write(self):
        """Write DLT."""
        self._validate_quality_preflight()
        quality_enabled = bool(
            getattr(self.dataflowSpec, "qualityConfig", None)
        )
        if quality_enabled:
            if isinstance(self.dataflowSpec, BronzeDataflowSpec):
                self.write_bronze()
            elif isinstance(self.dataflowSpec, SilverDataflowSpec):
                self.write_silver()
            else:
                raise Exception(
                    "Dataflow write not supported for type= "
                    f"{type(self.dataflowSpec)}"
                )
            # Quality sinks must consume the declared main dataset, not the
            # unchecked input view. This preserves engine routing, native
            # drop/fail expectations, row filters, and diagnostic cleanup.
            main_table = self._get_target_table_info()[1]
            if self.dataflowSpec.sinks and annotates_dqx(json.loads(self.dataflowSpec.qualityConfig)):
                self._write_sinks(main_table, drop_columns=DQX_DIAGNOSTIC_COLUMNS)
            else:
                self._write_sinks(main_table)
            return

        self._write_sinks(self.view_name)
        if isinstance(self.dataflowSpec, BronzeDataflowSpec):
            self.write_bronze()
        elif isinstance(self.dataflowSpec, SilverDataflowSpec):
            self.write_silver()
        else:
            raise Exception(
                f"Dataflow write not supported for type= {type(self.dataflowSpec)}"
            )

    def _write_sinks(self, source_view_name, **writer_options):
        if self.dataflowSpec.sinks:
            dlt_sinks = DataflowSpecUtils.get_sinks(self.dataflowSpec.sinks, self.spark)
            for dlt_sink in dlt_sinks:
                DLTSinkWriter(
                    self.spark, dlt_sink, source_view_name, **writer_options
                ).write_to_sink()

    def _validate_quality_preflight(self):
        """Reject invalid quality-engine rows before declaring output datasets."""
        quality_config_json = getattr(self.dataflowSpec, "qualityConfig", None)
        legacy_config = getattr(self.dataflowSpec, "dataQualityExpectations", None)
        if quality_config_json and legacy_config:
            raise ValueError(
                f"Flow {self.dataflowSpec.dataFlowId} cannot combine "
                "qualityConfig with dataQualityExpectations"
            )
        if not quality_config_json:
            return
        try:
            quality_config = json.loads(quality_config_json)
        except (TypeError, json.JSONDecodeError) as err:
            raise ValueError(
                f"Flow {self.dataflowSpec.dataFlowId} has invalid qualityConfig JSON"
            ) from err
        from databricks.labs.sdp_meta.quality.validation import (
            validate_runtime_quality_config,
        )
        validate_runtime_quality_config(quality_config)
        if quality_config.get("migration") == "full_refresh":
            raise ValueError(
                f"Flow {self.dataflowSpec.dataFlowId} has a pending quality "
                "migration; run the managed selective full refresh before "
                "starting this pipeline"
            )

        unsupported = []
        if getattr(self.dataflowSpec, "cdcApplyChanges", None):
            unsupported.append("cdcApplyChanges")
        if getattr(self.dataflowSpec, "cdcApplyChangesFlows", None):
            unsupported.append("cdcApplyChangesFlows")
        if getattr(self.dataflowSpec, "applyChangesFromSnapshot", None):
            unsupported.append("applyChangesFromSnapshot")
        if getattr(self.dataflowSpec, "appendFlows", None):
            unsupported.append("appendFlows")
        if getattr(
            self.dataflowSpec, "sourceFormat", ""
        ).lower() == "snapshot":
            unsupported.append("snapshot sourceFormat")
        if unsupported:
            raise ValueError(
                f"Flow {self.dataflowSpec.dataFlowId} quality engine does not support: "
                f"{', '.join(unsupported)}"
            )

        quarantine_target = self._get_quarantine_target_details()
        if not annotates_dqx(quality_config):
            required = ("database", "table") if self.uc_enabled else ("database", "table", "path")
            missing = [
                field for field in required
                if not str(quarantine_target.get(field) or "").strip()
            ]
            if missing:
                raise ValueError(
                    f"Flow {self.dataflowSpec.dataFlowId} quality engine requires complete "
                    f"quarantineTargetDetails; missing: {', '.join(missing)}"
                )
        configured_targets = {
            "main": self._get_target_details(),
            "quarantine": quarantine_target,
        }
        snapshot_targets = quality_config["output_targets"]
        mismatches = [
            name
            for name, configured in configured_targets.items()
            if target_identity(
                configured, include_path=not self.uc_enabled
            )
            != target_identity(
                snapshot_targets[name],
                include_path=not self.uc_enabled,
            )
        ]
        if mismatches:
            raise ValueError(
                f"Flow {self.dataflowSpec.dataFlowId} output target details "
                "differ from its immutable qualityConfig snapshot: "
                + ", ".join(mismatches)
            )

    def write_layer_with_quality_engine(self):
        """Declare main and quarantine outputs through the shared quality writer."""
        # Keep optional quality-engine dependencies off the legacy import path.
        from databricks.labs.sdp_meta.quality.writer import QualityEngineWriter

        return QualityEngineWriter(self).write()

    def _get_target_table_info(self):
        """Extract target table information from dataflow spec."""
        target_details = self._get_target_details()
        target_path = None if self.uc_enabled else target_details.get("path")
        target_cl = target_details.get('catalog', None)
        target_db_name = target_details['database']
        target_table_name = target_details['table']
        target_table = self._build_table_name(target_cl, target_db_name, target_table_name)
        return target_path, target_table, target_table_name

    def _get_table_comment(self, target_table, is_bronze=True):
        """Generate appropriate comment for the table."""
        layer_name = "bronze" if is_bronze else "silver"
        target_details = self._get_target_details()
        if 'comment' in target_details:
            return target_details.get('comment')
        return f"{layer_name} dlt table{target_table}"

    def _write_standard_table(self, is_bronze=True):
        """Write standard DLT table for bronze or silver layer."""
        target_path, target_table, target_table_name = self._get_target_table_info()
        comment = self._get_table_comment(target_table, is_bronze)

        # Get cluster_by_auto from dataflowSpec, default to False if not present
        cluster_by_auto = (
            self.dataflowSpec.clusterByAuto
            if hasattr(self.dataflowSpec, 'clusterByAuto')
            and self.dataflowSpec.clusterByAuto is not None
            else False
        )

        dp.table(
            self.write_to_delta,
            name=f"{target_table}",
            partition_cols=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.partitionColumns),
            cluster_by=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.clusterBy),
            cluster_by_auto=cluster_by_auto,
            table_properties=self.dataflowSpec.tableProperties,
            path=target_path,
            comment=comment,
            row_filter=self._get_row_filter(),
        )

    def write_layer_table(self):
        """Write Bronze or Silver tables using unified logic."""
        is_bronze = isinstance(self.dataflowSpec, BronzeDataflowSpec)
        if getattr(self.dataflowSpec, "qualityConfig", None):
            self.write_layer_with_quality_engine()
            return
        # Handle special cases first
        if is_bronze:
            bronze_spec = self.dataflowSpec
            # Handle snapshot format for bronze
            if bronze_spec.sourceFormat and bronze_spec.sourceFormat.lower() == "snapshot":
                if self.next_snapshot_and_version:
                    self.apply_changes_from_snapshot()
                else:
                    raise Exception("Snapshot reader function not provided!")
                self._handle_append_flows()
                return
            # Handle data quality expectations for bronze
            if bronze_spec.dataQualityExpectations and not self.cdcApplyChangesFlows:
                self.write_layer_with_dqe()
                self._handle_append_flows()
                return
        else:
            # Handle apply changes from snapshot for silver
            silver_spec = self.dataflowSpec
            if silver_spec.applyChangesFromSnapshot:
                self.apply_changes_from_snapshot()
                self._handle_append_flows()
                return
            # Handle data quality expectations for silver
            if silver_spec.dataQualityExpectations and not self.cdcApplyChangesFlows:
                self.write_layer_with_dqe()
                self._handle_append_flows()
                return
        # Multi-source AUTO CDC (issue #294) takes precedence over the
        # single-flow ``cdcApplyChanges`` branch and the standard write —
        # the init-time mutual-exclusion check guarantees only one of the
        # two CDC modes is set, but we still check first so the standard
        # write branch never fires when CDC flows are present.
        if self.cdcApplyChangesFlows:
            self.cdc_apply_changes_flows()
        elif self.dataflowSpec.cdcApplyChanges and not self.dataflowSpec.dataQualityExpectations:
            self.cdc_apply_changes()
        else:
            # Write standard table
            self._write_standard_table(is_bronze)
        # Handle append flows (common to both)
        self._handle_append_flows()

    def _handle_append_flows(self):
        """Handle append flows if they exist."""
        if self.dataflowSpec.appendFlows:
            self.write_append_flows()

    def _has_quarantine_expectations(self) -> bool:
        """Return whether this spec declares non-empty quarantine expectations."""
        if not self.dataflowSpec.dataQualityExpectations:
            return False
        expectations = json.loads(self.dataflowSpec.dataQualityExpectations)
        return isinstance(expectations, dict) and bool(
            expectations.get("expect_or_quarantine")
        )

    def write_bronze(self):
        """Write Bronze tables."""
        self.write_layer_table()

    def write_silver(self):
        """Write silver tables."""
        self.write_layer_table()

    def read_bronze(self) -> DataFrame:
        """Read Bronze Table."""
        logger.info("In read_bronze func")
        pipeline_reader = PipelineReaders(
            self.spark,
            self.dataflowSpec.sourceFormat,
            self.dataflowSpec.sourceDetails,
            self.dataflowSpec.readerConfigOptions,
            self.schema_json
        )
        bronze_dataflow_spec: BronzeDataflowSpec = self.dataflowSpec
        input_df = None
        if bronze_dataflow_spec.sourceFormat == "cloudFiles":
            input_df = pipeline_reader.read_dlt_cloud_files()
        elif bronze_dataflow_spec.sourceFormat == "delta" or bronze_dataflow_spec.sourceFormat == "snapshot":
            input_df = pipeline_reader.read_dlt_delta()
        elif bronze_dataflow_spec.sourceFormat == "eventhub" or bronze_dataflow_spec.sourceFormat == "kafka":
            input_df = pipeline_reader.read_kafka()
        else:
            raise Exception(f"{bronze_dataflow_spec.sourceFormat} source format not supported")
        return self.apply_custom_transform_fun(input_df)

    def apply_custom_transform_fun(self, input_df):
        if self.custom_transform_func:
            input_df = self.custom_transform_func(input_df, self.dataflowSpec)
        return input_df

    def get_silver_schema(self):
        """Get Silver table Schema."""
        silver_dataflow_spec: SilverDataflowSpec = self.dataflowSpec
        source_details = self._get_source_details()
        source_cl = source_details.get('catalog', None)
        source_cl_name = f"{source_cl}." if source_cl is not None else ''
        source_database = source_details["database"]
        source_table = source_details["table"]
        select_exp = silver_dataflow_spec.selectExp
        where_clause = silver_dataflow_spec.whereClause
        raw_delta_table_stream = self.spark.readStream.table(
            f"{source_cl_name}{source_database}.{source_table}"
        ) if self.uc_enabled else self.spark.readStream.load(
            path=source_details.get("path"),
            format="delta"
        )
        raw_delta_table_stream = select_silver_columns(raw_delta_table_stream, select_exp)
        raw_delta_table_stream = self.__apply_where_clause(where_clause, raw_delta_table_stream)
        return raw_delta_table_stream.schema

    def __apply_where_clause(self, where_clause, raw_delta_table_stream):
        """This method apply where clause provided in silver transformations

        Args:
            where_clause (_type_): _description_
            raw_delta_table_stream (_type_): _description_

        Returns:
            _type_: _description_
        """
        if where_clause:
            where_clause_str = " ".join(where_clause)
            if len(where_clause_str.strip()) > 0:
                for clause in where_clause:
                    raw_delta_table_stream = raw_delta_table_stream.where(clause)
        return raw_delta_table_stream

    def read_silver(self) -> DataFrame:
        """Read Silver tables."""
        silver_dataflow_spec: SilverDataflowSpec = self.dataflowSpec
        source_details = self._get_source_details()
        reader_config_opts = self._get_reader_config_options()
        source_cl = source_details.get('catalog', None)
        source_cl_name = f"{source_cl}." if source_cl is not None else ''
        source_database = source_details["database"]
        source_table = source_details["table"]
        select_exp = silver_dataflow_spec.selectExp
        where_clause = silver_dataflow_spec.whereClause
        if reader_config_opts:
            if silver_dataflow_spec.sourceFormat == "snapshot":
                bronze_df = self.spark.read.options(**reader_config_opts).table(
                    f"{source_cl_name}{source_database}.{source_table}"
                ) if self.uc_enabled else self.spark.read.options(
                    **reader_config_opts
                ).load(
                    path=source_details.get("path"),
                    format="delta"
                )
            else:
                bronze_df = self.spark.readStream.options(**reader_config_opts).table(
                    f"{source_cl_name}{source_database}.{source_table}"
                ) if self.uc_enabled else self.spark.readStream.options(
                    **reader_config_opts
                ).load(
                    path=source_details.get("path"),
                    format="delta"
                )
        else:
            if silver_dataflow_spec.sourceFormat == "snapshot":
                bronze_df = self.spark.read.table(
                    f"{source_cl_name}{source_database}.{source_table}"
                ) if self.uc_enabled else self.spark.read.load(
                    path=source_details.get("path"),
                    format="delta"
                )
            else:
                bronze_df = self.spark.readStream.table(
                    f"{source_cl_name}{source_database}.{source_table}"
                ) if self.uc_enabled else self.spark.readStream.load(
                    path=source_details.get("path"),
                    format="delta"
                )
        bronze_df = self._apply_transformations(bronze_df, select_exp, where_clause)
        bronze_df = self.apply_custom_transform_fun(bronze_df)
        return bronze_df

    def write_to_delta(self):
        """Write to Delta.

        Uses ``dp.read_stream`` (the LDP equivalent of the legacy
        ``dlt.read_stream``) to resolve the view from the pipeline's internal
        dataset graph.  ``spark.readStream.table`` is intentionally NOT used
        here: in legacy publishing mode it falls back to a catalog lookup and
        raises TABLE_OR_VIEW_NOT_FOUND instead of finding the LIVE-schema view.
        """
        return dp.read_stream(self.view_name)

    def apply_changes_from_snapshot(self):
        target_path = None if self.uc_enabled else self.dataflowSpec.targetDetails["path"]
        self.create_streaming_table(None, target_path)
        target_cl = self.dataflowSpec.targetDetails.get('catalog', None)
        target_db_name = self.dataflowSpec.targetDetails['database']
        target_table_name = self.dataflowSpec.targetDetails['table']
        target_table = self._build_table_name(target_cl, target_db_name, target_table_name)
        source = (
            (lambda latest_snapshot_version: self.next_snapshot_and_version(
                latest_snapshot_version, self.dataflowSpec
            ))
            if self.next_snapshot_and_version and not self.next_snapshot_and_version_from_source_view
            else self.view_name
        )

        dp.create_auto_cdc_from_snapshot_flow(
            target=target_table,
            source=source,
            keys=self.applyChangesFromSnapshot.keys,
            stored_as_scd_type=self.applyChangesFromSnapshot.scd_type,
            track_history_column_list=self.applyChangesFromSnapshot.track_history_column_list,
            track_history_except_column_list=self.applyChangesFromSnapshot.track_history_except_column_list,
        )

    def write_layer_with_dqe(self):
        """Write Bronze or Silver table with data quality expectations."""
        is_bronze = isinstance(self.dataflowSpec, BronzeDataflowSpec)
        flow_id = getattr(self.dataflowSpec, "dataFlowId", "<unknown>")
        data_quality_expectations_json = json.loads(self.dataflowSpec.dataQualityExpectations)

        expect_or_quarantine_dict = None
        expect_all_dict, expect_all_or_drop_dict, expect_all_or_fail_dict = self.get_dq_expectations()
        # Both bronze and silver layers support quarantine tables
        if "expect_or_quarantine" in data_quality_expectations_json:
            expect_or_quarantine_dict = data_quality_expectations_json["expect_or_quarantine"]
        if self.dataflowSpec.cdcApplyChanges:
            self.cdc_apply_changes()
        else:
            target_path, target_table, target_table_name = self._get_target_table_info()
            target_comment = self._get_table_comment(target_table, is_bronze)

            # Get cluster_by_auto from dataflowSpec, default to False if not present
            cluster_by_auto = (
                self.dataflowSpec.clusterByAuto
                if hasattr(self.dataflowSpec, 'clusterByAuto')
                and self.dataflowSpec.clusterByAuto is not None
                else False
            )
            # Create base table with expectations
            if expect_all_dict:
                dlt_table_with_expectation = dp.expect_all(expect_all_dict)(
                    dp.table(
                        self.write_to_delta,
                        name=f"{target_table}",
                        table_properties=self.dataflowSpec.tableProperties,
                        partition_cols=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.partitionColumns),
                        cluster_by=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.clusterBy),
                        cluster_by_auto=cluster_by_auto,
                        path=target_path,
                        comment=target_comment,
                        row_filter=self._get_row_filter(),
                    )
                )
            if expect_all_or_fail_dict:
                if not expect_all_dict:
                    dlt_table_with_expectation = dp.expect_all_or_fail(expect_all_or_fail_dict)(
                        dp.table(
                            self.write_to_delta,
                            name=f"{target_table}",
                            table_properties=self.dataflowSpec.tableProperties,
                            partition_cols=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.partitionColumns),
                            cluster_by=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.clusterBy),
                            cluster_by_auto=cluster_by_auto,
                            path=target_path,
                            comment=target_comment,
                            row_filter=self._get_row_filter(),
                        )
                    )
                else:
                    dlt_table_with_expectation = dp.expect_all_or_fail(expect_all_or_fail_dict)(
                        dlt_table_with_expectation)
            if expect_all_or_drop_dict:
                if not expect_all_dict and not expect_all_or_fail_dict:
                    dlt_table_with_expectation = dp.expect_all_or_drop(expect_all_or_drop_dict)(
                        dp.table(
                            self.write_to_delta,
                            name=f"{target_table}",
                            table_properties=self.dataflowSpec.tableProperties,
                            partition_cols=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.partitionColumns),
                            cluster_by=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.clusterBy),
                            cluster_by_auto=cluster_by_auto,
                            path=target_path,
                            comment=target_comment,
                            row_filter=self._get_row_filter(),
                        )
                    )
                else:
                    dlt_table_with_expectation = dp.expect_all_or_drop(expect_all_or_drop_dict)(
                        dlt_table_with_expectation)
            if (
                not expect_all_dict
                and not expect_all_or_fail_dict
                and not expect_all_or_drop_dict
            ):
                # ``expect_or_quarantine`` must still declare the primary
                # output. Keep its existing row-routing semantics unchanged;
                # the separately registered quarantine table below handles
                # the configured quarantine predicate.
                dlt_table_with_expectation = dp.table(
                    self.write_to_delta,
                    name=f"{target_table}",
                    table_properties=self.dataflowSpec.tableProperties,
                    partition_cols=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.partitionColumns),
                    cluster_by=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.clusterBy),
                    cluster_by_auto=cluster_by_auto,
                    path=target_path,
                    comment=target_comment,
                    row_filter=self._get_row_filter(),
                )
            # Handle quarantine table (Bronze and Silver layers)
        if expect_or_quarantine_dict:
            q_partition_cols = None
            q_cluster_by = None
            quarantine_target_details = self._get_quarantine_target_details()
            if quarantine_target_details.get("partition_columns"):
                q_partition_cols = [quarantine_target_details["partition_columns"]]

            if quarantine_target_details.get("cluster_by"):
                # Parse cluster_by if it's a string representation of a list
                cluster_by_value = quarantine_target_details['cluster_by']
                if isinstance(cluster_by_value, str) and cluster_by_value.strip().startswith(('[', "[")):
                    # Handle string representations like "['id', 'email']" or '["id", "email"]'
                    try:
                        parsed_cluster_by = ast.literal_eval(cluster_by_value)
                        if isinstance(parsed_cluster_by, list):
                            cluster_by_value = parsed_cluster_by
                    except (ValueError, SyntaxError):
                        # If parsing fails, keep as string and let get_partition_cols handle it
                        quarantine_table_name = quarantine_target_details.get('table', '')
                        msg = f"Invalid cluster_by {cluster_by_value} for {quarantine_table_name}"
                        logger.error(msg)
                q_cluster_by = DataflowSpecUtils.get_partition_cols(cluster_by_value)

            quarantine_path = None if self.uc_enabled else quarantine_target_details.get("path")
            quarantine_cl = quarantine_target_details.get('catalog', None)
            quarantine_db = quarantine_target_details.get('database', '')
            quarantine_table_name = quarantine_target_details.get('table', '')

            # Legacy onboarding allows missing targets on both old and newly
            # written rows. The primary output has already been registered.
            if not quarantine_table_name or quarantine_table_name.strip() == '':
                layer_name = "bronze" if is_bronze else "silver"
                msg = (
                    f"Flow {flow_id} ({layer_name}) has expect_or_quarantine rules but "
                    f"{layer_name}_quarantine_table is missing or empty"
                )
                logger.error(
                    msg
                    + "; skipping legacy quarantine output. "
                    "Re-onboard with the field set to enable quarantine."
                )
                return

            quarantine_table = self._build_table_name(quarantine_cl, quarantine_db, quarantine_table_name)
            layer_name = "bronze" if is_bronze else "silver"
            quarantine_comment = (
                quarantine_target_details.get('comment')
                if 'comment' in quarantine_target_details
                else f"{layer_name} dlt quarantine table {quarantine_table}"
            )

            # Get cluster_by_auto from quarantine configuration, default to False
            # Handle both string and boolean values since quarantineTargetDetails uses StringType
            q_cluster_by_auto_value = quarantine_target_details.get("cluster_by_auto", False)
            if isinstance(q_cluster_by_auto_value, str):
                q_cluster_by_auto = q_cluster_by_auto_value.lower().strip() == 'true'
            else:
                q_cluster_by_auto = bool(q_cluster_by_auto_value) if q_cluster_by_auto_value else False

            dp.expect_all_or_drop(expect_or_quarantine_dict)(
                dp.table(
                    self.write_to_delta,
                    name=f"{quarantine_table}",
                    table_properties=self.dataflowSpec.quarantineTableProperties,
                    partition_cols=q_partition_cols,
                    cluster_by=q_cluster_by,
                    cluster_by_auto=q_cluster_by_auto,
                    path=quarantine_path,
                    comment=quarantine_comment,
                    row_filter=self._get_quarantine_row_filter(),
                )
            )

    def write_append_flows(self):
        """Creates an append flow for the target specified in the dataflowSpec.

        This method creates a streaming table with the given schema and target path.
        It then appends the flow to the table using the specified parameters.

        Args:
            None

        Returns:
            None
        """
        if self.appendFlows is None:
            return
        for append_flow in self.appendFlows:
            struct_schema = None
            if self.schema_json:
                struct_schema = (
                    StructType.fromJson(self.schema_json)
                    if isinstance(self.dataflowSpec, BronzeDataflowSpec)
                    else self.silver_schema
                )
            target_details = self._get_target_details()

            append_flow_writer = AppendFlowWriter(
                self.spark, append_flow,
                target_details['table'],
                struct_schema,
                self.dataflowSpec.tableProperties,
                self.dataflowSpec.partitionColumns,
                self.dataflowSpec.clusterBy,
                self.dataflowSpec.clusterByAuto,
                self._get_row_filter()
            )
            append_flow_writer.write_flow()

    def cdc_apply_changes(self):
        """CDC Apply Changes against dataflowspec."""
        cdc_apply_changes = self.cdcApplyChanges
        if cdc_apply_changes is None:
            raise Exception("cdcApplychanges is None! ")

        struct_schema = None
        if self.schema_json:
            struct_schema = self.modify_schema_for_cdc_changes(cdc_apply_changes)

        target_path = None if self.uc_enabled else self.dataflowSpec.targetDetails["path"]

        self.create_streaming_table(struct_schema, target_path)

        apply_as_deletes = None
        if cdc_apply_changes.apply_as_deletes:
            apply_as_deletes = expr(cdc_apply_changes.apply_as_deletes)

        apply_as_truncates = None
        if cdc_apply_changes.apply_as_truncates:
            apply_as_truncates = expr(cdc_apply_changes.apply_as_truncates)

        target_cl = self.dataflowSpec.targetDetails.get('catalog', None)
        target_db_name = self.dataflowSpec.targetDetails['database']
        target_table_name = self.dataflowSpec.targetDetails['table']
        target_table = self._build_table_name(target_cl, target_db_name, target_table_name)

        # Handle comma-separated sequence columns using struct
        sequence_by = cdc_apply_changes.sequence_by
        if ',' in sequence_by:
            sequence_cols = [col.strip() for col in sequence_by.split(',')]
            sequence_by = struct(*sequence_cols)  # Use struct() from pyspark.sql.functions

        dp.create_auto_cdc_flow(
            target=target_table,
            source=self.view_name,
            keys=cdc_apply_changes.keys,
            sequence_by=sequence_by,
            where=cdc_apply_changes.where,
            ignore_null_updates=cdc_apply_changes.ignore_null_updates,
            apply_as_deletes=apply_as_deletes,
            apply_as_truncates=apply_as_truncates,
            column_list=cdc_apply_changes.column_list,
            except_column_list=cdc_apply_changes.except_column_list,
            stored_as_scd_type=cdc_apply_changes.scd_type,
            track_history_column_list=cdc_apply_changes.track_history_column_list,
            track_history_except_column_list=cdc_apply_changes.track_history_except_column_list,
            flow_name=cdc_apply_changes.flow_name,
            once=cdc_apply_changes.once,
            ignore_null_updates_column_list=cdc_apply_changes.ignore_null_updates_column_list,
            ignore_null_updates_except_column_list=cdc_apply_changes.ignore_null_updates_except_column_list
        )

    def cdc_apply_changes_flows(self):
        """Run N AUTO CDC flows into a single target table (issue #294).

        Creates the target streaming table ONCE — DLT mandates a single
        ``create_streaming_table`` call per target — then registers one
        ``dp.create_auto_cdc_flow`` per flow in the group. Every
        flow-specific call inherits the group's CDC configuration
        (``keys`` / ``sequence_by`` / ``scd_type`` / etc.) since DLT
        requires those to be identical across flows targeting the same
        streaming table. Per-flow overrides are limited to ``flow_name``
        and ``once``, which DLT supports on a per-call basis.

        Schema derivation reuses :meth:`modify_schema_for_cdc_changes`
        which duck-types on ``except_column_list``, ``sequence_by``,
        and ``scd_type`` — all present on
        :class:`CDCApplyChangesFlowGroup` — so the SCD2 ``__START_AT`` /
        ``__END_AT`` append logic stays identical.

        Source views are produced by :meth:`read_cdc_flows` at read-time
        and consumed here by name (``{flow.name}_cdc_view``).

        Row filters: UC row filters bind at table-creation time, not at
        write time. ``dp.create_auto_cdc_flow`` therefore has no
        ``row_filter`` knob — every flow targeting the same streaming
        table inherits the table-level filter. The spec-level
        ``rowFilter`` is wired through :meth:`create_streaming_table`
        below, so all N flows respect a single consistent policy on the
        merged target. This is the correct shape: row filters express
        WHO can read WHICH rows of the merged dataset, not how each
        upstream flow should filter on write.
        """
        group = self.cdcApplyChangesFlows
        if group is None:
            raise Exception("cdcApplyChangesFlows is None! ")

        struct_schema = None
        # Bronze derives the streaming-table schema from
        # ``self.schema_json`` if set; silver from ``self.silver_schema``.
        # The single-source path conditions on ``self.schema_json``;
        # ``modify_schema_for_cdc_changes`` then checks both possibilities
        # internally and returns ``None`` when no schema is available.
        if self.schema_json or self.silver_schema:
            struct_schema = self.modify_schema_for_cdc_changes(group)

        target_path = None if self.uc_enabled else self.dataflowSpec.targetDetails["path"]
        self.create_streaming_table(struct_schema, target_path)

        apply_as_deletes = expr(group.apply_as_deletes) if group.apply_as_deletes else None
        apply_as_truncates = expr(group.apply_as_truncates) if group.apply_as_truncates else None

        # Composite sequence_by ("ts,id") => struct(ts, id), same as the
        # single-flow path. The first column is also what
        # ``modify_schema_for_cdc_changes`` uses for the SCD2 timestamp
        # dtype lookup, so the two stay aligned.
        sequence_by = group.sequence_by
        if ',' in sequence_by:
            sequence_cols = [c.strip() for c in sequence_by.split(',')]
            sequence_by = struct(*sequence_cols)

        target_table = self._get_target_table_name()

        for flow in group.flows:
            dp.create_auto_cdc_flow(
                target=target_table,
                source=f"{flow.name}_cdc_view",
                keys=group.keys,
                sequence_by=sequence_by,
                where=group.where,
                ignore_null_updates=group.ignore_null_updates,
                apply_as_deletes=apply_as_deletes,
                apply_as_truncates=apply_as_truncates,
                column_list=group.column_list,
                except_column_list=group.except_column_list,
                stored_as_scd_type=group.scd_type,
                track_history_column_list=group.track_history_column_list,
                track_history_except_column_list=group.track_history_except_column_list,
                flow_name=flow.name,
                once=flow.once,
                ignore_null_updates_column_list=group.ignore_null_updates_column_list,
                ignore_null_updates_except_column_list=group.ignore_null_updates_except_column_list,
            )

    def modify_schema_for_cdc_changes(self, cdc_apply_changes):
        if isinstance(self.dataflowSpec, BronzeDataflowSpec) and self.schema_json is None:
            return None
        if isinstance(self.dataflowSpec, SilverDataflowSpec) and self.silver_schema is None:
            return None

        struct_schema = None
        if isinstance(self.dataflowSpec, BronzeDataflowSpec) and self.schema_json is not None:
            struct_schema = StructType.fromJson(self.schema_json)
        elif isinstance(self.dataflowSpec, SilverDataflowSpec):
            struct_schema = self.silver_schema

        if struct_schema is None:
            return None

        # Resolve the sequence-by column's dtype up front, independent of
        # ``except_column_list``. Previously this lookup lived *inside* the
        # ``if except_column_list:`` block, so an SCD2 table with an explicit
        # schema but no except-list never got its __START_AT/__END_AT columns
        # appended. The lookup uses the full (pre-prune) schema; the sequence
        # column is never a member of except_column_list, so ordering is safe.
        sequence_by = cdc_apply_changes.sequence_by.strip()
        sequence_lookup_col = (
            sequence_by if ',' not in sequence_by
            else sequence_by.split(',', 1)[0].strip()
        )
        name_to_dtype = {f.name: f.dataType for f in struct_schema.fields}
        sequenced_by_data_type = name_to_dtype.get(sequence_lookup_col)

        if cdc_apply_changes.except_column_list:
            # Hoist per-field-invariant work out of the loop. On wide schemas
            # (hundreds of columns) the previous O(N*M) membership check plus
            # repeated string parsing dominated graph build time.
            except_set = set(cdc_apply_changes.except_column_list)
            struct_schema = StructType(
                [f for f in struct_schema.fields if f.name not in except_set]
            )

        if struct_schema and cdc_apply_changes.scd_type == "2" and sequenced_by_data_type is not None:
            struct_schema.add(StructField("__START_AT", sequenced_by_data_type))
            struct_schema.add(StructField("__END_AT", sequenced_by_data_type))
        return struct_schema

    def create_streaming_table(self, struct_schema, target_path=None):
        expect_all_dict, expect_all_or_drop_dict, expect_all_or_fail_dict = self.get_dq_expectations()

        target_cl = self.dataflowSpec.targetDetails.get('catalog', None)
        target_db_name = self.dataflowSpec.targetDetails['database']
        target_table_name = self.dataflowSpec.targetDetails['table']
        target_table = self._build_table_name(target_cl, target_db_name, target_table_name)

        # Get cluster_by_auto from dataflowSpec, default to False if not present
        cluster_by_auto = (
            self.dataflowSpec.clusterByAuto
            if hasattr(self.dataflowSpec, 'clusterByAuto')
            and self.dataflowSpec.clusterByAuto is not None
            else False
        )

        dp.create_streaming_table(
            name=target_table,
            table_properties=self.dataflowSpec.tableProperties,
            partition_cols=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.partitionColumns),
            cluster_by=DataflowSpecUtils.get_partition_cols(self.dataflowSpec.clusterBy),
            cluster_by_auto=cluster_by_auto,
            path=target_path,
            schema=struct_schema,
            expect_all=expect_all_dict,
            expect_all_or_drop=expect_all_or_drop_dict,
            expect_all_or_fail=expect_all_or_fail_dict,
            row_filter=self._get_row_filter(),
        )

    def get_dq_expectations(self):
        """
        Retrieves the data quality expectations for the table.

        Returns:
            A tuple containing three dictionaries:
            - expect_all_dict: A dictionary containing the 'expect_all' data quality expectations.
            - expect_all_or_drop_dict: A dictionary containing the 'expect_all_or_drop' data quality expectations.
            - expect_all_or_fail_dict: A dictionary containing the 'expect_all_or_fail' data quality expectations.
        """
        expect_all_dict = None
        expect_all_or_drop_dict = None
        expect_all_or_fail_dict = None
        if self.table_has_expectations():
            data_quality_expectations_json = json.loads(self.dataflowSpec.dataQualityExpectations)
            if "expect_all" in data_quality_expectations_json:
                expect_all_dict = data_quality_expectations_json["expect_all"]
            if "expect" in data_quality_expectations_json:
                expect_all_dict = data_quality_expectations_json["expect"]
            if "expect_all_or_drop" in data_quality_expectations_json:
                expect_all_or_drop_dict = data_quality_expectations_json["expect_all_or_drop"]
            if "expect_or_drop" in data_quality_expectations_json:
                expect_all_or_drop_dict = data_quality_expectations_json["expect_or_drop"]
            if "expect_all_or_fail" in data_quality_expectations_json:
                expect_all_or_fail_dict = data_quality_expectations_json["expect_all_or_fail"]
            if "expect_or_fail" in data_quality_expectations_json:
                expect_all_or_fail_dict = data_quality_expectations_json["expect_or_fail"]
        return expect_all_dict, expect_all_or_drop_dict, expect_all_or_fail_dict

    def run_dlt(self):
        """Run DLT."""
        logger.info("in run_dlt function")
        self.read()
        self.write()

    @staticmethod
    def invoke_dlt_pipeline(spark,
                            layer,
                            bronze_custom_transform_func: Callable = None,
                            silver_custom_transform_func: Callable = None,
                            bronze_next_snapshot_and_version: Callable = None,
                            silver_next_snapshot_and_version: Callable = None):
        """Invoke dlt pipeline will launch dlt with given dataflowspec.

        Args:
            spark (_type_): _description_
            layer (_type_): _description_
        """

        dataflowspec_list = None
        if "bronze" == layer.lower():
            dataflowspec_list = DataflowSpecUtils.get_bronze_dataflow_spec(spark)
            DataflowPipeline._launch_dlt_flow(
                spark, "bronze", dataflowspec_list, bronze_custom_transform_func, bronze_next_snapshot_and_version
            )
        elif "silver" == layer.lower():
            dataflowspec_list = DataflowSpecUtils.get_silver_dataflow_spec(spark)
            DataflowPipeline._launch_dlt_flow(
                spark, "silver", dataflowspec_list, silver_custom_transform_func, silver_next_snapshot_and_version
            )
        elif "bronze_silver" == layer.lower():
            bronze_dataflowspec_list = DataflowSpecUtils.get_bronze_dataflow_spec(spark)
            DataflowPipeline._launch_dlt_flow(
                spark, "bronze", bronze_dataflowspec_list, bronze_custom_transform_func,
                bronze_next_snapshot_and_version
            )
            silver_dataflowspec_list = DataflowSpecUtils.get_silver_dataflow_spec(spark)
            DataflowPipeline._launch_dlt_flow(
                spark, "silver", silver_dataflowspec_list, silver_custom_transform_func,
                silver_next_snapshot_and_version
            )

    @staticmethod
    def _launch_dlt_flow(
        spark, layer, dataflowspec_list, custom_transform_func=None, next_snapshot_and_version: Callable = None
    ):
        for dataflowSpec in dataflowspec_list:
            logger.info("Printing Dataflow Spec")
            logger.info(dataflowSpec)
            quarantine_input_view_name = None
            if hasattr(dataflowSpec, 'quarantineTargetDetails') and dataflowSpec.quarantineTargetDetails is not None \
                    and dataflowSpec.quarantineTargetDetails != {}:

                qrt_cl = dataflowSpec.quarantineTargetDetails.get('catalog', None)
                qrt_db = dataflowSpec.quarantineTargetDetails['database'].replace('.', '_')
                qrt_table = dataflowSpec.quarantineTargetDetails['table']
                if not DataflowPipeline._is_dpm_enabled(spark):
                    quarantine_input_view_name = f"{qrt_table}_{layer}_quarantine_inputview"
                else:
                    qrt_cl_str = f"{qrt_cl}_" if qrt_cl is not None else ''
                    quarantine_input_view_name = (
                        f"{qrt_cl_str}{qrt_db}_{qrt_table}"
                        f"_{layer}_quarantine_inputview"
                    )
                    quarantine_input_view_name = quarantine_input_view_name.replace(".", "").lower()
            else:
                logger.info("quarantine_input_view_name set to None")
            target_cl = dataflowSpec.targetDetails.get('catalog', None)
            target_db = dataflowSpec.targetDetails['database'].replace('.', '_')
            target_table = dataflowSpec.targetDetails['table']
            # In legacy publishing mode all tables live in the LIVE virtual schema,
            # so view names must NOT include the catalog/database prefix — they must
            # match exactly what dp.temporary_view registered. In DPM, keep the full
            # prefix so names stay unique across catalogs/schemas.
            if not DataflowPipeline._is_dpm_enabled(spark):
                target_view_name = f"{target_table}_{layer}_inputview"
            else:
                target_cl_str = f"{target_cl}_" if target_cl is not None else ''
                target_view_name = f"{target_cl_str}{target_db}_{target_table}_{layer}_inputview"
                target_view_name = target_view_name.replace(".", "").lower()
            dlt_data_flow = DataflowPipeline(
                spark,
                dataflowSpec,
                target_view_name,
                quarantine_input_view_name,
                custom_transform_func,
                next_snapshot_and_version
            )
            dlt_data_flow.run_dlt()

    # Additional optimization methods for common patterns
    # Platform-reported publishing mode per pipeline id, so the pipelines API is
    # called at most once per pipeline per process (see _get_platform_publishing_mode).
    # Values are True (default), False (legacy), or None (API failure / unknown mode
    # already observed for this pipeline — fall back to the conf check without
    # retrying the API).
    _platform_publishing_mode_cache = {}

    @staticmethod
    def _get_platform_publishing_mode(spark):
        """Return True for default publishing mode, False for legacy, or None if unknown.

        The Lakeflow runtime exposes the running pipeline's id as ``pipelines.id``.
        We ask the pipelines API for ``effective_publishing_mode`` because a pipeline
        configured with ``target`` can report default mode while ``pipelines.schema``
        is unset in Spark conf (issue #250). Returns None when the id is missing,
        the API call fails, or the response is not recognised, so the caller can
        fall back to the Spark conf check. Detection must never fail a pipeline.

        Successful results, API failures, and unrecognised modes are all cached
        under the pipeline id so a single process makes at most one control-plane
        call per pipeline, even when many dataflow specs are evaluated.
        """
        pipeline_id = spark.conf.get("pipelines.id", "").strip()
        if not pipeline_id:
            return None
        cache = DataflowPipeline._platform_publishing_mode_cache
        if pipeline_id in cache:
            return cache[pipeline_id]
        try:
            from databricks.sdk import WorkspaceClient
            pipeline = WorkspaceClient().pipelines.get(pipeline_id=pipeline_id)
            mode = str(pipeline.as_dict().get("effective_publishing_mode", "")).upper()
        except Exception as e:  # noqa: BLE001 - any failure falls back to the conf check
            logger.warning(
                "Could not read publishing mode for pipeline %s from the pipelines API; "
                "falling back to pipelines.schema. Error: %s", pipeline_id, e,
            )
            cache[pipeline_id] = None
            return None
        if "DEFAULT" in mode:
            result = True
        elif "LEGACY" in mode:
            result = False
        else:
            logger.warning(
                "Unrecognised effective_publishing_mode=%r for pipeline %s; "
                "falling back to pipelines.schema.", mode, pipeline_id,
            )
            cache[pipeline_id] = None
            return None
        cache[pipeline_id] = result
        return result

    @staticmethod
    def _is_dpm_enabled(spark):
        """Return True when the pipeline publishes in default publishing mode (DPM).

        The platform's effective publishing mode is used when it is available.
        Otherwise fall back to ``pipelines.schema``, which only default-mode
        pipelines expose through Spark conf.
        """
        platform_mode = DataflowPipeline._get_platform_publishing_mode(spark)
        if platform_mode is not None:
            return platform_mode
        return bool(spark.conf.get("pipelines.schema", "").strip())

    @staticmethod
    def _build_fully_qualified_table_name(catalog, database, table):
        """Build catalog.schema.table (or schema.table without catalog).

        Source table reads are not Lakeflow dataset declarations, so they must
        stay qualified even when output datasets run in legacy publishing mode.
        """
        catalog_prefix = f"{catalog}." if catalog else ''
        return f"{catalog_prefix}{database}.{table}"

    def _build_table_name(self, catalog, database, table):
        """Build a table name appropriate for the pipeline's publishing mode.

        Legacy publishing mode (pipelines.target is set): returns the bare table
        name only — LDP rejects schema-qualified names in the LIVE virtual schema
        and raises DLTAnalysisException.

        Default publishing mode (DPM): returns fully-qualified catalog.schema.table.
        """
        if self.is_legacy_publishing_mode:
            return table
        catalog_prefix = f"{catalog}." if catalog else ''
        return f"{catalog_prefix}{database}.{table}"

    def _get_source_table_info(self):
        """Extract source table information."""
        source_details = self._get_source_details()
        catalog = source_details.get('catalog', None)
        database = source_details["database"]
        table = source_details["table"]
        return self._build_fully_qualified_table_name(catalog, database, table), source_details

    def _get_target_table_name(self):
        """Get the fully qualified target table name."""
        target_details = self._get_target_details()
        catalog = target_details.get('catalog', None)
        database = target_details['database']
        table = target_details['table']
        return self._build_table_name(catalog, database, table)

    def _create_dataframe_reader(self, is_streaming=True, reader_options=None):
        """Create a DataFrame reader with common configuration."""
        if reader_options is None:
            reader_options = {}
        if is_streaming:
            reader = self.spark.readStream
        else:
            reader = self.spark.read
        if reader_options:
            reader = reader.options(**reader_options)
        return reader

    def _read_from_source(self, source_format, is_streaming=True):
        """Generic method to read from different source formats."""
        source_table_name, source_details = self._get_source_table_info()
        reader_options = self._get_reader_config_options()
        reader = self._create_dataframe_reader(is_streaming, reader_options)
        if source_format == "snapshot" or not is_streaming:
            if self.uc_enabled:
                return reader.table(source_table_name)
            else:
                return reader.load(path=source_details.get("path"), format="delta")
        else:
            if self.uc_enabled:
                return reader.table(source_table_name)
            else:
                return reader.load(path=source_details.get("path"), format="delta")

    def _apply_transformations(self, df, select_exp=None, where_clause=None):
        """Apply common transformations (select and where) to a DataFrame."""
        if select_exp:
            df = select_silver_columns(df, select_exp)
        if where_clause:
            where_clause_str = " ".join(where_clause)
            if len(where_clause_str.strip()) > 0:
                for clause in where_clause:
                    df = df.where(clause)
        return df
