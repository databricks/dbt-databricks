import re
import warnings
from dataclasses import fields
from multiprocessing import get_context
from typing import Any, Optional
from unittest.mock import Mock, patch

import agate
import dbt.flags as flags
import pytest
from agate import Row
from dbt.config import RuntimeConfig
from dbt_common.clients.agate_helper import merge_tables
from dbt_common.events.event_manager_client import add_callback_to_manager
from dbt_common.exceptions import (
    DbtConfigError,
    DbtDatabaseError,
    DbtRuntimeError,
    DbtValidationError,
)

from dbt.adapters.databricks import DatabricksAdapter, __version__, constants
from dbt.adapters.databricks.catalogs._relation import DatabricksCatalogRelation
from dbt.adapters.databricks.column import DatabricksColumn
from dbt.adapters.databricks.credentials import (
    CATALOG_KEY_IN_SESSION_PROPERTIES,
)
from dbt.adapters.databricks.impl import (
    DESCRIBE_TABLE_EXTENDED_MACRO_NAME,
    DatabricksConfig,
    DatabricksDescribeJsonMetadata,
    DatabricksRelationInfo,
    IncrementalTableAPI,
    MaterializedViewAPI,
    MetricViewAPI,
    StreamingTableAPI,
    ViewAPI,
    get_identifier_list_string,
)
from dbt.adapters.databricks.relation import (
    DatabricksRelation,
    DatabricksRelationType,
    DatabricksTableType,
)
from dbt.adapters.databricks.relation_configs.column_mask import ColumnMaskConfig
from dbt.adapters.databricks.relation_configs.column_tags import (
    ColumnTagsConfig,
    ColumnTagsProcessor,
)
from dbt.adapters.databricks.relation_configs.constraints import (
    ConstraintsConfig,
    ConstraintsProcessor,
)
from dbt.adapters.databricks.relation_configs.incremental import IncrementalTableConfig
from dbt.adapters.databricks.relation_configs.materialized_view import MaterializedViewConfig
from dbt.adapters.databricks.relation_configs.metric_view import MetricViewConfig
from dbt.adapters.databricks.relation_configs.row_filter import RowFilterConfig, RowFilterProcessor
from dbt.adapters.databricks.relation_configs.streaming_table import StreamingTableConfig
from dbt.adapters.databricks.relation_configs.tags import TagsConfig, TagsProcessor
from dbt.adapters.databricks.relation_configs.view import ViewConfig
from dbt.adapters.databricks.utils import check_not_found_error
from tests.unit.utils import config_from_parts_or_dicts


def test_databricks_config_declares_skip_not_matched_step():
    # Must match the key the merge macro reads (`skip_not_matched_step`), not the typo.
    names = {f.name for f in fields(DatabricksConfig)}
    assert "skip_not_matched_step" in names
    assert "skip_non_matched_step" not in names


def _catalog_row(column_name: str) -> dict:
    """Mimics the dict shape `_get_columns_for_catalog` yields per column."""
    return {
        "table_database": "cat",
        "table_schema": "schema",
        "table_name": "model",
        "table_type": "table",
        "table_owner": "root",
        "table_comment": None,
        "column_index": 0,
        "column_name": column_name,
        "column_type": "bigint",
        "comment": None,
    }


class DatabricksAdapterBase:
    @pytest.fixture(autouse=True)
    def setUp(self):
        flags.STRICT_MODE = False

        self.project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "quoting": {
                "identifier": False,
                "schema": False,
            },
            "config-version": 2,
        }

        self.profile_cfg = {
            "outputs": {
                "test": {
                    "type": "databricks",
                    "catalog": "main",
                    "schema": "analytics",
                    "host": "yourorg.databricks.com",
                    "http_path": "sql/protocolv1/o/1234567890123456/1234-567890-test123",
                }
            },
            "target": "test",
        }

    def _get_config(
        self,
        token: Optional[str] = "dapiXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX",
        session_properties: Optional[dict[str, str]] = {"spark.sql.ansi.enabled": "true"},
        **kwargs: Any,
    ) -> RuntimeConfig:
        if token:
            self.profile_cfg["outputs"]["test"]["token"] = token
        if session_properties:
            self.profile_cfg["outputs"]["test"]["session_properties"] = session_properties

        for key, val in kwargs.items():
            self.profile_cfg["outputs"]["test"][key] = val

        return config_from_parts_or_dicts(self.project_cfg, self.profile_cfg)


class TestDatabricksAdapter(DatabricksAdapterBase):
    @pytest.fixture(autouse=True)
    def _stub_spog_probe(self):
        """Stub `probe_host` to keep connection-open tests offline."""
        from dbt.adapters.databricks.spog.probe import HostMetadata

        with patch(
            "dbt.adapters.databricks.spog.probe.probe_host",
            return_value=HostMetadata(host_type=None),
        ):
            yield

    @pytest.mark.parametrize(
        "column_names",
        [
            ["Principal", "ActionType", "ObjectType", "ObjectKey"],
            ["principal", "actiontype", "objecttype", "objectkey"],
            ["principal", "actionType", "objectType", "objectKey"],
        ],
    )
    def test_standardize_grants_dict_ignores_column_name_case(self, column_names):
        grants_table = agate.Table(
            [
                ["analysts", "SELECT", "TABLE", "catalog.schema.model"],
                ["engineers", "SELECT", "TABLE", "catalog.schema.model"],
                ["owner", "OWN", "TABLE", "catalog.schema.model"],
                ["catalog_user", "USE CATALOG", "CATALOG", "catalog"],
            ],
            column_names=column_names,
        )
        adapter = DatabricksAdapter(self._get_config(), get_context("spawn"))

        assert adapter.standardize_grants_dict(grants_table) == {
            "SELECT": ["analysts", "engineers"]
        }

    def test_two_catalog_settings(self):
        with pytest.raises(DbtConfigError) as excinfo:
            self._get_config(
                session_properties={
                    CATALOG_KEY_IN_SESSION_PROPERTIES: "catalog",
                    "spark.sql.ansi.enabled": "true",
                }
            )

        expected_message = (
            'Got duplicate keys: (`databricks.catalog` in session_properties) all map to "database"'
        )

        assert expected_message in str(excinfo.value)

    def test_database_and_catalog_settings(self):
        with pytest.raises(DbtConfigError) as excinfo:
            self._get_config(catalog="main", database="database")

        assert 'Got duplicate keys: (catalog) all map to "database"' in str(excinfo.value)

    def test_reserved_connection_parameters(self):
        with pytest.raises(DbtConfigError) as excinfo:
            self._get_config(connection_parameters={"server_hostname": "theirorg.databricks.com"})

        assert "The connection parameter `server_hostname` is reserved." in str(excinfo.value)

    def test_invalid_http_headers(self):
        def test_http_headers(http_header):
            with pytest.raises(DbtConfigError) as excinfo:
                self._get_config(connection_parameters={"http_headers": http_header})

            assert "The connection parameter `http_headers` should be dict of strings" in str(
                excinfo.value
            )

        test_http_headers("a")
        test_http_headers(["a", "b"])
        test_http_headers({"a": 1, "b": 2})

    def test_invalid_custom_user_agent(self):
        with pytest.raises(DbtValidationError) as excinfo:
            config = self._get_config()
            adapter = DatabricksAdapter(config, get_context("spawn"))
            with patch(
                "dbt.adapters.databricks.global_state.GlobalState.get_invocation_env",
                return_value="(Some-thing)",
            ):
                connection = adapter.acquire_connection("dummy")
                connection.handle  # trigger lazy-load

        assert "Invalid invocation environment" in str(excinfo.value)

    def test_custom_user_agent(self):
        config = self._get_config()
        adapter = DatabricksAdapter(config, get_context("spawn"))

        with patch(
            "dbt.adapters.databricks.handle.dbsql.connect",
            new=self._connect_func(expected_invocation_env="databricks-workflows"),
        ):
            with patch(
                "dbt.adapters.databricks.global_state.GlobalState.get_invocation_env",
                return_value="databricks-workflows",
            ):
                connection = adapter.acquire_connection("dummy")
                connection.handle  # trigger lazy-load

    def test_environment_single_http_header(self):
        self._test_environment_http_headers(
            http_headers_str='{"test":{"jobId":1,"runId":12123}}',
            expected_http_headers=[("test", '{"jobId": 1, "runId": 12123}')],
        )

    def test_environment_multiple_http_headers(self):
        self._test_environment_http_headers(
            http_headers_str='{"test":{"jobId":1,"runId":12123},"dummy":{"jobId":1,"runId":12123}}',
            expected_http_headers=[
                ("test", '{"jobId": 1, "runId": 12123}'),
                ("dummy", '{"jobId": 1, "runId": 12123}'),
            ],
        )

    def test_environment_users_http_headers_intersection_error(self):
        with pytest.raises(DbtValidationError) as excinfo:
            self._test_environment_http_headers(
                http_headers_str='{"t":{"jobId":1,"runId":12123},"d":{"jobId":1,"runId":12123}}',
                expected_http_headers=[],
                user_http_headers={"t": "test", "nothing": "nothing"},
            )

        assert "Intersection with reserved http_headers in keys: {'t'}" in str(excinfo.value)

    def test_environment_users_http_headers_union_success(self):
        self._test_environment_http_headers(
            http_headers_str='{"t":{"jobId":1,"runId":12123},"d":{"jobId":1,"runId":12123}}',
            user_http_headers={"nothing": "nothing"},
            expected_http_headers=[
                ("t", '{"jobId": 1, "runId": 12123}'),
                ("d", '{"jobId": 1, "runId": 12123}'),
                ("nothing", "nothing"),
            ],
        )

    def test_environment_http_headers_string(self):
        self._test_environment_http_headers(
            http_headers_str='{"string":"some-string"}',
            expected_http_headers=[("string", "some-string")],
        )

    def _test_environment_http_headers(
        self, http_headers_str, expected_http_headers, user_http_headers=None
    ):
        if user_http_headers:
            config = self._get_config(connection_parameters={"http_headers": user_http_headers})
        else:
            config = self._get_config()

        adapter = DatabricksAdapter(config, get_context("spawn"))

        with patch(
            "dbt.adapters.databricks.handle.dbsql.connect",
            new=self._connect_func(expected_http_headers=expected_http_headers),
        ):
            with patch(
                "dbt.adapters.databricks.global_state.GlobalState.get_http_session_headers",
                return_value=http_headers_str,
            ):
                connection = adapter.acquire_connection("dummy")
                connection.handle  # trigger lazy-load

    @pytest.mark.skip("not ready")
    def test_oauth_settings(self):
        config = self._get_config(token=None)

        adapter = DatabricksAdapter(config, get_context("spawn"))

        with patch(
            "dbt.adapters.databricks.handle.dbsql.connect",
            new=self._connect_func(expected_no_token=True),
        ):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

    @pytest.mark.skip("not ready")
    def test_client_creds_settings(self):
        config = self._get_config(client_id="foo", client_secret="bar")

        adapter = DatabricksAdapter(config, get_context("spawn"))

        with patch(
            "dbt.adapters.databricks.handle.dbsql.connect",
            new=self._connect_func(expected_client_creds=True),
        ):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

    def _connect_func(
        self,
        *,
        expected_catalog="main",
        expected_invocation_env=None,
        expected_http_headers=None,
        expected_no_token=None,
        expected_client_creds=None,
    ):
        def connect(
            server_hostname,
            http_path,
            credentials_provider,
            http_headers,
            session_configuration,
            catalog,
            _user_agent_entry,
            **kwargs,
        ):
            assert server_hostname == "yourorg.databricks.com"
            assert http_path == "sql/protocolv1/o/1234567890123456/1234-567890-test123"

            if not (expected_no_token or expected_client_creds):
                assert (
                    credentials_provider()().get("Authorization")
                    == "Bearer dapiXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
                )
            if expected_client_creds:
                assert kwargs.get("client_id") == "foo"
                assert kwargs.get("client_secret") == "bar"
            assert session_configuration["spark.sql.ansi.enabled"] == "true"
            if expected_catalog is None:
                assert catalog is None
            else:
                assert catalog == expected_catalog
            if expected_invocation_env is not None:
                assert (
                    _user_agent_entry
                    == f"dbt-databricks/{__version__.version}; {expected_invocation_env}"
                )
            else:
                assert _user_agent_entry == f"dbt-databricks/{__version__.version}"
            if expected_http_headers is None:
                assert http_headers is None
            else:
                assert http_headers == expected_http_headers
            return Mock()

        return connect

    def test_databricks_sql_connector_connection(self):
        self._test_databricks_sql_connector_connection(self._connect_func())

    def _test_databricks_sql_connector_connection(self, connect):
        config = self._get_config()
        adapter = DatabricksAdapter(config, get_context("spawn"))

        with patch("dbt.adapters.databricks.handle.dbsql.connect", new=connect):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            assert connection.state == "open"
            assert connection.handle
            assert (
                connection.credentials.http_path
                == "sql/protocolv1/o/1234567890123456/1234-567890-test123"
            )
            assert connection.credentials.token == "dapiXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
            assert connection.credentials.schema == "analytics"
            assert len(connection.credentials.session_properties) == 1
            assert connection.credentials.session_properties["spark.sql.ansi.enabled"] == "true"

    def test_databricks_sql_connector_catalog_connection(self):
        self._test_databricks_sql_connector_catalog_connection(
            self._connect_func(expected_catalog="main")
        )

    def _test_databricks_sql_connector_catalog_connection(self, connect):
        config = self._get_config()
        adapter = DatabricksAdapter(config, get_context("spawn"))

        with patch("dbt.adapters.databricks.handle.dbsql.connect", new=connect):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            assert connection.state == "open"
            assert connection.handle
            assert (
                connection.credentials.http_path
                == "sql/protocolv1/o/1234567890123456/1234-567890-test123"
            )
            assert connection.credentials.token == "dapiXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
            assert connection.credentials.schema == "analytics"
            assert connection.credentials.database == "main"

    def test_databricks_sql_connector_http_header_connection(self):
        self._test_databricks_sql_connector_http_header_connection(
            {"aaa": "xxx"}, self._connect_func(expected_http_headers=[("aaa", "xxx")])
        )
        self._test_databricks_sql_connector_http_header_connection(
            {"aaa": "xxx", "bbb": "yyy"},
            self._connect_func(expected_http_headers=[("aaa", "xxx"), ("bbb", "yyy")]),
        )

    def _test_databricks_sql_connector_http_header_connection(self, http_headers, connect):
        config = self._get_config(connection_parameters={"http_headers": http_headers})
        adapter = DatabricksAdapter(config, get_context("spawn"))

        with patch("dbt.adapters.databricks.handle.dbsql.connect", new=connect):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            assert connection.state == "open"
            assert connection.handle
            assert (
                connection.credentials.http_path
                == "sql/protocolv1/o/1234567890123456/1234-567890-test123"
            )
            assert connection.credentials.token == "dapiXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
            assert connection.credentials.schema == "analytics"

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_list_relations_without_caching__no_relations(self, _):
        with patch.object(DatabricksAdapter, "get_relations_without_caching") as mocked:
            mocked.return_value = []
            adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
            assert adapter.list_relations("database", "schema") == []

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_list_relations_without_caching__some_relations(self, _):
        with patch.object(DatabricksAdapter, "get_relations_without_caching") as mocked:
            mocked.return_value = [
                DatabricksRelationInfo("name", "table", "hudi", "owner", "external")
            ]
            adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
            relations = adapter.list_relations("database", "schema")
            assert len(relations) == 1
            relation = relations[0]
            assert relation.identifier == "name"
            assert relation.database == "database"
            assert relation.schema == "schema"
            assert relation.type == DatabricksRelationType.Table
            assert relation.databricks_table_type == DatabricksTableType.External
            assert relation.owner == "owner"
            assert relation.is_external_table
            assert relation.is_hudi

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_list_relations_without_caching__hive_relation(self, _):
        with patch.object(DatabricksAdapter, "get_relations_without_caching") as mocked:
            mocked.return_value = [DatabricksRelationInfo("name", "table", None, None, None)]
            adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
            relations = adapter.list_relations("database", "schema")
            assert len(relations) == 1
            relation = relations[0]
            assert relation.identifier == "name"
            assert relation.database == "database"
            assert relation.schema == "schema"
            assert relation.type == DatabricksRelationType.Table
            assert not relation.has_information()

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_get_schema_for_catalog__no_columns(self, _):
        with patch.object(DatabricksAdapter, "_list_relations_with_information") as list_info:
            list_info.return_value = [(Mock(), "info")]
            with patch.object(DatabricksAdapter, "_get_columns_for_catalog") as get_columns:
                get_columns.return_value = []
                adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
                table = adapter._get_schema_for_catalog("database", "schema", "name")
                assert len(table.rows) == 0

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_get_schema_for_catalog__some_columns(self, _):
        with patch.object(DatabricksAdapter, "_list_relations_with_information") as list_info:
            list_info.return_value = [(Mock(), "info")]
            with patch.object(DatabricksAdapter, "_get_columns_for_catalog") as get_columns:
                get_columns.return_value = [
                    {"name": "col1", "type": "string", "comment": "comment"},
                    {"name": "col2", "type": "string", "comment": "comment"},
                ]
                adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
                table = adapter._get_schema_for_catalog("database", "schema", "name")
                assert len(table.rows) == 2
                assert table.column_names == ("name", "type", "comment")

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_get_schema_for_catalog__metadata_columns_are_always_text(self, _):
        # column_name "12345" forces agate's DEFAULT_TYPE_TESTER to infer Number
        # for column_name unless it is force-typed Text by the adapter.
        with patch.object(DatabricksAdapter, "_list_relations_with_information") as list_info:
            list_info.return_value = [(Mock(), "info")]
            with patch.object(DatabricksAdapter, "_get_columns_for_catalog") as get_columns:
                get_columns.return_value = [_catalog_row("12345")]
                adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
                table = adapter._get_schema_for_catalog("cat", "schema", "name")

        types = dict(zip(table.column_names, table.column_types))
        for col in (
            "table_database",
            "table_schema",
            "table_name",
            "table_type",
            "table_owner",
            "table_comment",
            "column_name",
            "column_type",
            "comment",
        ):
            assert col in types, f"missing metadata column {col!r}"
            assert isinstance(types[col], agate.data_types.text.Text), (
                f"{col!r} must be Text, got {type(types[col]).__name__}"
            )

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_get_schema_for_catalog__results_merge_across_schemas(self, _):
        # Two schemas whose column_name values would force agate to infer
        # different types (Text vs Number) without the text_only override.
        # `catch_as_completed` merges per-schema results via `merge_tables`, so
        # a type mismatch surfaces there as the user-visible RuntimeError.
        with patch.object(DatabricksAdapter, "_list_relations_with_information") as list_info:
            list_info.return_value = [(Mock(), "info")]
            with patch.object(DatabricksAdapter, "_get_columns_for_catalog") as get_columns:
                adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
                get_columns.return_value = [_catalog_row("id")]
                table_a = adapter._get_schema_for_catalog("cat", "schema_a", "id")
                get_columns.return_value = [_catalog_row("12345")]
                table_b = adapter._get_schema_for_catalog("cat", "schema_b", "id")

        merged = merge_tables([table_a, table_b])
        assert len(merged.rows) == 2
        types = dict(zip(merged.column_names, merged.column_types))
        assert isinstance(types["column_name"], agate.data_types.text.Text)

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_get_schema_for_catalog__no_columns_emits_no_warnings(self, _):
        # An empty schema must not spam RuntimeWarnings about forced columns
        # missing from the (empty) table; that's the exact `dbt docs generate`
        # scenario the fix targets.
        with patch.object(DatabricksAdapter, "_list_relations_with_information") as list_info:
            list_info.return_value = [(Mock(), "info")]
            with patch.object(DatabricksAdapter, "_get_columns_for_catalog") as get_columns:
                get_columns.return_value = []
                adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
                with warnings.catch_warnings():
                    warnings.simplefilter("error", RuntimeWarning)
                    table = adapter._get_schema_for_catalog("database", "schema", "name")
        assert len(table.rows) == 0

    @patch("dbt.adapters.databricks.api_client.DatabricksApiClient")
    def test_get_schema_for_catalog__omitted_none_columns_emit_no_warnings(self, _):
        # `to_column_dict` omits None-valued keys, so a schema with no owner or comments
        # yields rows without `table_owner`, `table_comment` and `comment`.
        row = {
            k: v
            for k, v in _catalog_row("12345").items()
            if k not in ("table_owner", "table_comment", "comment")
        }
        with patch.object(DatabricksAdapter, "_list_relations_with_information") as list_info:
            list_info.return_value = [(Mock(), "info")]
            with patch.object(DatabricksAdapter, "_get_columns_for_catalog") as get_columns:
                get_columns.return_value = [row]
                adapter = DatabricksAdapter(Mock(flags={}), get_context("spawn"))
                with warnings.catch_warnings():
                    warnings.simplefilter("error", RuntimeWarning)
                    table = adapter._get_schema_for_catalog("cat", "schema", "name")

        assert "comment" not in table.column_names
        types = dict(zip(table.column_names, table.column_types))
        assert isinstance(types["column_name"], agate.data_types.text.Text)

    def test_simple_catalog_relation(self):
        self.maxDiff = None
        rel_type = DatabricksRelation.get_relation_type.Table

        relation = DatabricksRelation.create(
            database="test_catalog",
            schema="default_schema",
            identifier="mytable",
            type=rel_type,
        )
        assert relation.database == "test_catalog"

    def expected_column(self, real_vals):
        default_col = {
            "table_database": None,
            "table_schema": None,
            "table_name": None,
            "table_type": "table",
            "table_owner": "root",
            "table_comment": None,
            "column": "col1",
            "column_index": 0,
            "dtype": None,
            "mask": None,
            "numeric_scale": None,
            "numeric_precision": None,
            "char_size": None,
            "comment": None,
            "not_null": None,
            "databricks_tags": None,
        }

        default_col.update(real_vals)
        return default_col

    def test_parse_relation(self):
        self.maxDiff = None
        rel_type = DatabricksRelation.get_relation_type.Table

        relation = DatabricksRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )
        assert relation.database is None

        # Mimics the output of Spark with a DESCRIBE TABLE EXTENDED
        plain_rows = [
            ("col1", "decimal(22,0)", "comment"),
            ("col2", "string", "comment"),
            ("dt", "date", None),
            ("struct_col", "struct<struct_inner_col:string>", None),
            ("# Partition Information", "data_type", None),
            ("# col_name", "data_type", "comment"),
            ("dt", "date", None),
            (None, None, None),
            ("# Detailed Table Information", None),
            ("Database", None),
            ("Owner", "root", None),
            ("Created Time", "Wed Feb 04 18:15:00 UTC 1815", None),
            ("Last Access", "Wed May 20 19:25:00 UTC 1925", None),
            ("Type", "MANAGED", None),
            ("Provider", "delta", None),
            ("Location", "/mnt/vo", None),
            (
                "Serde Library",
                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                None,
            ),
            ("InputFormat", "org.apache.hadoop.mapred.SequenceFileInputFormat", None),
            (
                "OutputFormat",
                "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat",
                None,
            ),
            ("Partition Provider", "Catalog", None),
        ]

        input_cols = [Row(keys=["col_name", "data_type", "comment"], values=r) for r in plain_rows]

        config = self._get_config()
        metadata, rows = DatabricksAdapter(config, get_context("spawn")).parse_describe_extended(
            relation, input_cols
        )

        assert metadata == {
            "# col_name": "data_type",
            "dt": "date",
            None: None,
            "# Detailed Table Information": None,
            "Database": None,
            "Owner": "root",
            "Created Time": "Wed Feb 04 18:15:00 UTC 1815",
            "Last Access": "Wed May 20 19:25:00 UTC 1925",
            "Type": "MANAGED",
            "Provider": "delta",
            "Location": "/mnt/vo",
            "Serde Library": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            "InputFormat": "org.apache.hadoop.mapred.SequenceFileInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat",
            "Partition Provider": "Catalog",
        }

        assert len(rows) == 4
        assert rows[0].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "col1",
                "column_index": 0,
                "dtype": "decimal(22,0)",
                "comment": "comment",
            }
        )

        assert rows[1].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "col2",
                "column_index": 1,
                "dtype": "string",
                "comment": "comment",
            }
        )

        assert rows[2].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "dt",
                "column_index": 2,
                "dtype": "date",
            }
        )

        assert rows[3].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct<struct_inner_col:string>",
            }
        )

    def test_parse_relation_with_integer_owner(self):
        self.maxDiff = None
        rel_type = DatabricksRelation.get_relation_type.Table

        relation = DatabricksRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )
        assert relation.database is None

        # Mimics the output of Spark with a DESCRIBE TABLE EXTENDED
        plain_rows = [
            ("col1", "decimal(22,0)", "comment"),
            ("# Detailed Table Information", None, None),
            ("Owner", 1234, None),
        ]

        input_cols = [Row(keys=["col_name", "data_type", "comment"], values=r) for r in plain_rows]

        config = self._get_config()
        _, rows = DatabricksAdapter(config, get_context("spawn")).parse_describe_extended(
            relation, input_cols
        )

        assert rows[0].to_column_dict().get("table_owner") == "1234"

    def test_parse_relation_with_statistics(self):
        self.maxDiff = None
        rel_type = DatabricksRelation.get_relation_type.Table

        relation = DatabricksRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )
        assert relation.database is None

        # Mimics the output of Spark with a DESCRIBE TABLE EXTENDED
        plain_rows = [
            ("col1", "decimal(22,0)", "comment"),
            ("# Partition Information", "data_type", None),
            (None, None, None),
            ("# Detailed Table Information", None, None),
            ("Database", None, None),
            ("Owner", "root", None),
            ("Created Time", "Wed Feb 04 18:15:00 UTC 1815", None),
            ("Last Access", "Wed May 20 19:25:00 UTC 1925", None),
            ("Comment", "Table model description", None),
            ("Statistics", "1109049927 bytes, 14093476 rows", None),
            ("Type", "MANAGED", None),
            ("Provider", "delta", None),
            ("Location", "/mnt/vo", None),
            (
                "Serde Library",
                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                None,
            ),
            ("InputFormat", "org.apache.hadoop.mapred.SequenceFileInputFormat", None),
            (
                "OutputFormat",
                "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat",
                None,
            ),
            ("Partition Provider", "Catalog", None),
        ]

        input_cols = [Row(keys=["col_name", "data_type", "comment"], values=r) for r in plain_rows]

        config = self._get_config()
        metadata, rows = DatabricksAdapter(config, get_context("spawn")).parse_describe_extended(
            relation, input_cols
        )

        assert metadata == {
            None: None,
            "# Detailed Table Information": None,
            "Database": None,
            "Owner": "root",
            "Created Time": "Wed Feb 04 18:15:00 UTC 1815",
            "Last Access": "Wed May 20 19:25:00 UTC 1925",
            "Comment": "Table model description",
            "Statistics": "1109049927 bytes, 14093476 rows",
            "Type": "MANAGED",
            "Provider": "delta",
            "Location": "/mnt/vo",
            "Serde Library": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            "InputFormat": "org.apache.hadoop.mapred.SequenceFileInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat",
            "Partition Provider": "Catalog",
        }

        assert len(rows) == 1
        assert rows[0].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "table_comment": "Table model description",
                "column": "col1",
                "column_index": 0,
                "comment": "comment",
                "dtype": "decimal(22,0)",
                "mask": None,
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 1109049927,
                "stats:rows:description": "",
                "stats:rows:include": True,
                "stats:rows:label": "rows",
                "stats:rows:value": 14093476,
            }
        )

    def test_relation_with_database(self):
        config = self._get_config()
        adapter = DatabricksAdapter(config, get_context("spawn"))
        r1 = adapter.Relation.create(schema="different", identifier="table")
        assert r1.database is None
        r2 = adapter.Relation.create(database="something", schema="different", identifier="table")
        assert r2.database == "something"

    def test_parse_columns_from_information_with_table_type_and_delta_provider(self):
        self.maxDiff = None
        rel_type = DatabricksRelation.get_relation_type.Table

        # Mimics the output of Spark in the information column
        information = (
            "Database: default_schema\n"
            "Table: mytable\n"
            "Owner: root\n"
            "Created Time: Wed Feb 04 18:15:00 UTC 1815\n"
            "Last Access: Wed May 20 19:25:00 UTC 1925\n"
            "Created By: Spark 3.0.1\n"
            "Type: MANAGED\n"
            "Provider: delta\n"
            "Statistics: 123456789 bytes\n"
            "Location: /mnt/vo\n"
            "Serde Library: org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe\n"
            "InputFormat: org.apache.hadoop.mapred.SequenceFileInputFormat\n"
            "OutputFormat: org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat\n"
            "Partition Provider: Catalog\n"
            "Partition Columns: [`dt`]\n"
            "Schema: root\n"
            " |-- col1: decimal(22,0) (nullable = true)\n"
            " |-- col2: string (nullable = true)\n"
            " |-- dt: date (nullable = true)\n"
            " |-- struct_col: struct (nullable = true)\n"
            " |    |-- struct_inner_col: string (nullable = true)\n"
        )
        relation = DatabricksRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )

        config = self._get_config()
        columns = DatabricksAdapter(config, get_context("spawn")).parse_columns_from_information(
            relation, information
        )
        assert len(columns) == 4
        assert columns[0].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "col1",
                "column_index": 0,
                "dtype": "decimal(22,0)",
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 123456789,
            }
        )

        assert columns[3].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct",
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 123456789,
            }
        )

    def test_parse_columns_from_information_with_view_type(self):
        self.maxDiff = None
        rel_type = DatabricksRelation.get_relation_type.View
        information = (
            "Database: default_schema\n"
            "Table: myview\n"
            "Owner: root\n"
            "Created Time: Wed Feb 04 18:15:00 UTC 1815\n"
            "Last Access: UNKNOWN\n"
            "Created By: Spark 3.0.1\n"
            "Type: VIEW\n"
            "View Text: WITH base (\n"
            "    SELECT * FROM source_table\n"
            ")\n"
            "SELECT col1, col2, dt FROM base\n"
            "View Original Text: WITH base (\n"
            "    SELECT * FROM source_table\n"
            ")\n"
            "SELECT col1, col2, dt FROM base\n"
            "View Catalog and Namespace: spark_catalog.default\n"
            "View Query Output Columns: [col1, col2, dt]\n"
            "Table Properties: [view.query.out.col.1=col1, view.query.out.col.2=col2, "
            "transient_lastDdlTime=1618324324, view.query.out.col.3=dt, "
            "view.catalogAndNamespace.part.0=spark_catalog, "
            "view.catalogAndNamespace.part.1=default]\n"
            "Serde Library: org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe\n"
            "InputFormat: org.apache.hadoop.mapred.SequenceFileInputFormat\n"
            "OutputFormat: org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat\n"
            "Storage Properties: [serialization.format=1]\n"
            "Schema: root\n"
            " |-- col1: decimal(22,0) (nullable = true)\n"
            " |-- col2: string (nullable = true)\n"
            " |-- dt: date (nullable = true)\n"
            " |-- struct_col: struct (nullable = true)\n"
            " |    |-- struct_inner_col: string (nullable = true)\n"
        )
        relation = DatabricksRelation.create(
            schema="default_schema", identifier="myview", type=rel_type
        )

        config = self._get_config()
        columns = DatabricksAdapter(config, get_context("spawn")).parse_columns_from_information(
            relation, information
        )
        assert len(columns) == 4
        assert columns[1].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "col2",
                "column_index": 1,
                "dtype": "string",
            }
        )

        assert columns[3].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct",
            }
        )

    def test_parse_columns_from_information_with_table_type_and_parquet_provider(self):
        self.maxDiff = None
        rel_type = DatabricksRelation.get_relation_type.Table

        information = (
            "Database: default_schema\n"
            "Table: mytable\n"
            "Owner: root\n"
            "Created Time: Wed Feb 04 18:15:00 UTC 1815\n"
            "Last Access: Wed May 20 19:25:00 UTC 1925\n"
            "Created By: Spark 3.0.1\n"
            "Type: MANAGED\n"
            "Provider: parquet\n"
            "Statistics: 1234567890 bytes, 12345678 rows\n"
            "Location: /mnt/vo\n"
            "Serde Library: org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe\n"
            "InputFormat: org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat\n"
            "OutputFormat: org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat\n"
            "Schema: root\n"
            " |-- col1: decimal(22,0) (nullable = true)\n"
            " |-- col2: string (nullable = true)\n"
            " |-- dt: date (nullable = true)\n"
            " |-- struct_col: struct (nullable = true)\n"
            " |    |-- struct_inner_col: string (nullable = true)\n"
        )
        relation = DatabricksRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )

        config = self._get_config()
        columns = DatabricksAdapter(config, get_context("spawn")).parse_columns_from_information(
            relation, information
        )
        assert len(columns) == 4
        assert columns[2].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "dt",
                "column_index": 2,
                "dtype": "date",
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 1234567890,
                "stats:rows:description": "",
                "stats:rows:include": True,
                "stats:rows:label": "rows",
                "stats:rows:value": 12345678,
            }
        )

        assert columns[3].to_column_dict(omit_none=False) == self.expected_column(
            {
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct",
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 1234567890,
                "stats:rows:description": "",
                "stats:rows:include": True,
                "stats:rows:label": "rows",
                "stats:rows:value": 12345678,
            }
        )

    def test_describe_table_extended_2048_char_limit(self):
        """GIVEN a list of table_names whos total character length exceeds 2048 characters
        WHEN the environment variable DBT_DESCRIBE_TABLE_2048_CHAR_BYPASS is "true"
        THEN the identifier list is replaced with "*"
        """

        table_names = set([f"customers_{i}" for i in range(200)])

        # By default, don't limit the number of characters
        assert get_identifier_list_string(table_names) == "|".join(table_names)

        # If environment variable is set, then limit the number of characters
        with patch(
            "dbt.adapters.databricks.global_state.GlobalState.get_char_limit_bypass",
            return_value="true",
        ):
            # Long list of table names is capped
            assert get_identifier_list_string(table_names) == "*"

            # Short list of table names is not capped
            assert get_identifier_list_string(list(table_names)[:5]) == "|".join(
                list(table_names)[:5]
            )

    def test_describe_table_extended_should_not_limit(self):
        """GIVEN a list of table_names whos total character length exceeds 2048 characters
        WHEN the environment variable DBT_DESCRIBE_TABLE_2048_CHAR_BYPASS is not set
        THEN the identifier list is not truncated
        """

        table_names = set([f"customers_{i}" for i in range(200)])

        # By default, don't limit the number of characters
        assert get_identifier_list_string(table_names) == "|".join(table_names)

    def test_describe_table_extended_should_limit(self):
        """GIVEN a list of table_names whos total character length exceeds 2048 characters
        WHEN the environment variable DBT_DESCRIBE_TABLE_2048_CHAR_BYPASS is "true"
        THEN the identifier list is replaced with "*"
        """

        table_names = set([f"customers_{i}" for i in range(200)])

        # If environment variable is set, then limit the number of characters
        with patch(
            "dbt.adapters.databricks.global_state.GlobalState.get_char_limit_bypass",
            return_value="true",
        ):
            # Long list of table names is capped
            assert get_identifier_list_string(table_names) == "*"

    def test_describe_table_extended_may_limit(self):
        """GIVEN a list of table_names whos total character length does not 2048 characters
        WHEN the environment variable DBT_DESCRIBE_TABLE_2048_CHAR_BYPASS is "true"
        THEN the identifier list is not truncated
        """

        table_names = set([f"customers_{i}" for i in range(200)])

        # If environment variable is set, then we may limit the number of characters
        with patch(
            "dbt.adapters.databricks.global_state.GlobalState.get_char_limit_bypass",
            return_value="true",
        ):
            # But a short list of table names is not capped
            assert get_identifier_list_string(list(table_names)[:5]) == "|".join(
                list(table_names)[:5]
            )

    def test_generate_unique_temporary_table_suffix_adds_unique_identifier(self):
        suffix_initial = "dbt_tmp"

        result = DatabricksAdapter.generate_unique_temporary_table_suffix(suffix_initial)
        assert result != suffix_initial
        assert result.startswith(suffix_initial)
        assert result != DatabricksAdapter.generate_unique_temporary_table_suffix(suffix_initial)

    def test_generate_unique_temporary_table_suffix_generates_no_new_illegal_characters(self):
        suffix_initial = "dbt_tmp"

        result = DatabricksAdapter.generate_unique_temporary_table_suffix(suffix_initial)
        assert not re.match(r"[^A-Za-z0-9_]+", result.replace(suffix_initial, ""))


class TestCheckNotFound:
    def test_prefix(self):
        assert check_not_found_error("Runtime error \n Database 'dbt' not found")

    def test_no_prefix_or_suffix(self):
        assert check_not_found_error("Database not found")

    def test_quotes(self):
        assert check_not_found_error("Database '`dbt`' not found")

    def test_suffix(self):
        assert check_not_found_error("Database not found and \n foo")

    def test_error_condition(self):
        assert check_not_found_error("[SCHEMA_NOT_FOUND]")

    def test_unexpected_error(self):
        assert not check_not_found_error("[DATABASE_NOT_FOUND]")
        assert not check_not_found_error("Schema foo not found")
        assert not check_not_found_error("Database 'foo' not there")


class TestGetPersistDocColumns(DatabricksAdapterBase):
    @pytest.fixture
    def adapter(self, setUp) -> DatabricksAdapter:
        return DatabricksAdapter(self._get_config(), get_context("spawn"))

    def create_column(self, name, comment) -> DatabricksColumn:
        return DatabricksColumn(
            column=name,
            dtype="string",
            comment=comment,
        )

    def test_get_persist_doc_columns_empty(self, adapter):
        assert adapter.get_persist_doc_columns([], {}) == {}

    def test_get_persist_doc_columns_no_match(self, adapter):
        existing = [self.create_column("col1", "comment1")]
        column_dict = {"col2": {"name": "col2", "description": "comment2"}}
        assert adapter.get_persist_doc_columns(existing, column_dict) == {}

    def test_get_persist_doc_columns_full_match(self, adapter):
        existing = [self.create_column("col1", "comment1")]
        column_dict = {"col1": {"name": "col1", "description": "comment1"}}
        assert adapter.get_persist_doc_columns(existing, column_dict) == {}

    def test_get_persist_doc_columns_partial_match(self, adapter):
        existing = [self.create_column("col1", "comment1")]
        column_dict = {"col1": {"name": "col1", "description": "comment2"}}
        assert adapter.get_persist_doc_columns(existing, column_dict) == column_dict

    def test_get_persist_doc_columns_mixed(self, adapter):
        existing = [
            self.create_column("col1", "comment1"),
            self.create_column("col2", "comment2"),
        ]
        column_dict = {
            "col1": {"name": "col1", "description": "comment2"},
            "col2": {"name": "col2", "description": "comment2"},
        }
        expected = {
            "col1": {"name": "col1", "description": "comment2"},
        }
        assert adapter.get_persist_doc_columns(existing, column_dict) == expected

    def test_get_persist_doc_columns_case_mismatch(self, adapter):
        """Test that case mismatches between column names are handled correctly (issue #1215)."""
        # Database column is Account_ID, YAML schema is account_id
        existing = [self.create_column("Account_ID", "")]
        column_dict = {"account_id": {"name": "account_id", "description": "Account ID column"}}
        result = adapter.get_persist_doc_columns(existing, column_dict)
        # Should use the YAML schema column name in the returned dict
        expected = {
            "Account_ID": {"name": "account_id", "description": "Account ID column"},
        }
        assert result == expected

    def test_get_persist_doc_columns_case_mismatch_no_update_needed(self, adapter):
        """Test that case mismatches are handled when no update is needed."""
        existing = [self.create_column("Account_ID", "Account ID column")]
        column_dict = {"account_id": {"name": "account_id", "description": "Account ID column"}}
        result = adapter.get_persist_doc_columns(existing, column_dict)
        # No update needed since comments match
        assert result == {}


class TestGetColumnsByDbrVersion(DatabricksAdapterBase):
    @pytest.fixture
    def adapter(self, setUp) -> DatabricksAdapter:
        return DatabricksAdapter(self._get_config(), get_context("spawn"))

    @pytest.fixture
    def unity_relation(self):
        """Relation for Unity Catalog (not hive metastore)"""
        return DatabricksRelation.create(
            database="test_catalog",  # Unity catalog database
            schema="test_schema",
            identifier="test_table",
            type=DatabricksRelation.Table,
        )

    @patch(
        "dbt.adapters.databricks.behaviors.columns.GetColumnsByDescribe._get_columns_with_comments"
    )
    def test_get_columns_legacy_logic(self, mock_get_columns, adapter, unity_relation):
        # Return value less than 0 means version is older than 16.2
        with patch.object(adapter, "compare_dbr_version", return_value=-1):
            with patch.object(adapter, "has_capability", return_value=False):
                mock_get_columns.return_value = [
                    {"col_name": "col1", "data_type": "string", "comment": "comment1"},
                ]

                result = adapter.get_columns_in_relation(unity_relation)
                mock_get_columns.assert_called_with(adapter, unity_relation, "get_columns_comments")

                assert len(result) == 1
                assert result[0].column == "col1"
                assert result[0].dtype == "string"

    @patch(
        "dbt.adapters.databricks.behaviors.columns.GetColumnsByDescribe._get_columns_with_comments"
    )
    def test_get_columns_new_logic(self, mock_get_columns, adapter, unity_relation):
        # Mock capability system to have JSON column metadata capability
        with patch.object(adapter, "has_capability", return_value=True):
            json_data = (
                '{"columns": [{"name": "col1", "type": {"name": "string"}, "comment": "comment1"}]}'
            )
            mock_get_columns.return_value = [{"json_metadata": json_data}]
            result = adapter.get_columns_in_relation(unity_relation)

            mock_get_columns.assert_called_with(
                adapter, unity_relation, "get_columns_comments_as_json"
            )

            assert len(result) == 1
            assert result[0].column == "col1"
            assert result[0].dtype == "string"
            assert result[0].comment == "comment1"

    @pytest.mark.parametrize("compare_dbr_version", [-1, 1])
    @patch(
        "dbt.adapters.databricks.behaviors.columns.GetColumnsByDescribe._get_columns_with_comments"
    )
    def test_get_columns_streaming_table_legacy_logic(
        self, mock_get_columns, adapter, unity_relation, compare_dbr_version
    ):
        streaming_relation = DatabricksRelation.create(
            database=unity_relation.database,
            schema=unity_relation.schema,
            identifier=unity_relation.identifier,
            type=DatabricksRelation.StreamingTable,
        )
        # Return value less than 0 means version is older than 17.1
        with patch.object(adapter, "compare_dbr_version", return_value=compare_dbr_version):
            with patch.object(adapter, "has_capability", return_value=False):
                mock_get_columns.return_value = [
                    {"col_name": "stream_col", "data_type": "int", "comment": "streaming col"},
                ]
                result = adapter.get_columns_in_relation(streaming_relation)
                mock_get_columns.assert_called_with(
                    adapter, streaming_relation, "get_columns_comments"
                )
                assert len(result) == 1
                assert result[0].column == "stream_col"
                assert result[0].dtype == "int"
                assert result[0].comment == "streaming col"

    @patch(
        "dbt.adapters.databricks.behaviors.columns.GetColumnsByDescribe._get_columns_with_comments"
    )
    def test_get_columns_materialized_view(self, mock_get_columns, adapter, unity_relation):
        mv_relation = DatabricksRelation.create(
            database=unity_relation.database,
            schema=unity_relation.schema,
            identifier=unity_relation.identifier,
            type=DatabricksRelation.MaterializedView,
        )
        # For MVs, always use legacy logic, regardless of DBR version
        with patch.object(adapter, "compare_dbr_version", return_value=1):
            with patch.object(adapter, "has_capability", return_value=True):
                mock_get_columns.return_value = [
                    {"col_name": "mv_col", "data_type": "string", "comment": "mv col"},
                ]
                result = adapter.get_columns_in_relation(mv_relation)
            mock_get_columns.assert_called_with(adapter, mv_relation, "get_columns_comments")
            assert len(result) == 1
            assert result[0].column == "mv_col"
            assert result[0].dtype == "string"
            assert result[0].comment == "mv col"

    @patch(
        "dbt.adapters.databricks.behaviors.columns.GetColumnsByDescribe._get_columns_with_comments"
    )
    def test_get_columns_foreign_table_uses_legacy_logic(
        self, mock_get_columns, adapter, unity_relation
    ):
        foreign_relation = DatabricksRelation.create(
            database=unity_relation.database,
            schema=unity_relation.schema,
            identifier=unity_relation.identifier,
            type=DatabricksRelationType.Foreign,
        )
        # Foreign/federated tables don't support AS JSON — always use legacy logic
        with patch.object(adapter, "has_capability", return_value=True):
            mock_get_columns.return_value = [
                {"col_name": "federated_col", "data_type": "string", "comment": ""},
            ]
            result = adapter.get_columns_in_relation(foreign_relation)
        assert mock_get_columns.call_count == 1
        mock_get_columns.assert_called_with(adapter, foreign_relation, "get_columns_comments")
        assert len(result) == 1
        assert result[0].column == "federated_col"
        assert result[0].dtype == "string"

    @patch(
        "dbt.adapters.databricks.behaviors.columns.GetColumnsByDescribe._get_columns_with_comments"
    )
    def test_get_columns_fallback_on_known_error(self, mock_get_columns, adapter, unity_relation):
        """Test that UNSUPPORTED_FEATURE in DbtDatabaseError triggers fallback to legacy logic"""
        with patch.object(adapter, "has_capability", return_value=True):
            # Mock the first call to raise PARSE_SYNTAX_ERROR
            # Mock the second call (fallback) to return legacy data
            mock_get_columns.side_effect = [
                DbtDatabaseError(
                    "[UNSUPPORTED_FEATURE.DESC_JSON_TABLE_TYPE] The feature is not supported: "
                    "DESCRIBE AS JSON not supported for table type of [table_name]. "
                    "Please try again without the AS JSON clause."
                ),
                [
                    {
                        "col_name": "fallback_col",
                        "data_type": "string",
                        "comment": "fallback comment",
                    }
                ],
            ]

            result = adapter.get_columns_in_relation(unity_relation)

            # Verify two calls were made: first with AS JSON, then with legacy
            assert mock_get_columns.call_count == 2
            mock_get_columns.assert_any_call(
                adapter, unity_relation, "get_columns_comments_as_json"
            )
            mock_get_columns.assert_any_call(adapter, unity_relation, "get_columns_comments")

            # Verify the result comes from the fallback (legacy) logic
            assert len(result) == 1
            assert result[0].column == "fallback_col"
            assert result[0].dtype == "string"
            assert result[0].comment == "fallback comment"

    @patch(
        "dbt.adapters.databricks.behaviors.columns.GetColumnsByDescribe._get_columns_with_comments"
    )
    def test_get_columns_reraises_other_database_errors(
        self, mock_get_columns, adapter, unity_relation
    ):
        """Test that unknown types of DbtDatabaseError is re-raised"""
        with patch.object(adapter, "has_capability", return_value=True):
            # Mock to raise a different database error that should be re-raised
            mock_get_columns.side_effect = DbtDatabaseError("Some other database error")

            # Verify the exception is re-raised
            with pytest.raises(DbtDatabaseError, match="Some other database error"):
                adapter.get_columns_in_relation(unity_relation)

            # Verify only one call was made (no fallback)
            assert mock_get_columns.call_count == 1
            mock_get_columns.assert_called_with(
                adapter, unity_relation, "get_columns_comments_as_json"
            )


class TestFetchJsonMetadata(DatabricksAdapterBase):
    @pytest.fixture
    def adapter(self):
        with patch("dbt.adapters.databricks.connections.DatabricksConnectionManager"):
            adapter = DatabricksAdapter(self._get_config(), get_context("spawn"))
            yield adapter

    @pytest.fixture
    def relation(self):
        return DatabricksRelation.create(
            database="catalog",
            schema="schema",
            identifier="table",
            type=DatabricksRelation.Table,
        )

    def _macro_result(self, json_metadata):
        """Build a minimal execute_macro return value with one row carrying json_metadata."""
        row = Mock()
        row.get = Mock(return_value=json_metadata)
        result = Mock()
        result.rows = [row]
        return result

    def test_valid_json_metadata_parsed(self, adapter, relation):
        """Happy path: well-formed json_metadata is returned as a dict."""
        with patch.object(adapter, "execute_macro", return_value=self._macro_result('{"a": 1}')):
            assert adapter.fetch_json_metadata(relation) == {"a": 1}

    def test_malformed_json_wrapped(self, adapter, relation):
        """A malformed JSON string triggers json.JSONDecodeError, wrapped by the adapter."""
        with patch.object(adapter, "execute_macro", return_value=self._macro_result("not-json")):
            with pytest.raises(
                DbtRuntimeError,
                match="Failed to parse json metadata from describe table extended as json",
            ):
                adapter.fetch_json_metadata(relation)

    def test_none_json_metadata_wrapped(self, adapter, relation):
        """A missing json_metadata column (None) triggers TypeError, wrapped by the adapter."""
        with patch.object(adapter, "execute_macro", return_value=self._macro_result(None)):
            with pytest.raises(
                DbtRuntimeError,
                match="Failed to parse json metadata from describe table extended as json",
            ):
                adapter.fetch_json_metadata(relation)

    def test_empty_rows_wrapped(self, adapter, relation):
        """No rows from execute_macro triggers IndexError, wrapped by the adapter."""
        empty_result = Mock()
        empty_result.rows = []
        with patch.object(adapter, "execute_macro", return_value=empty_result):
            with pytest.raises(
                DbtRuntimeError,
                match="Failed to parse json metadata from describe table extended as json",
            ):
                adapter.fetch_json_metadata(relation)


class TestIsDescribeAsJsonSupported(DatabricksAdapterBase):
    @pytest.fixture
    def adapter(self):
        with patch("dbt.adapters.databricks.connections.DatabricksConnectionManager"):
            adapter = DatabricksAdapter(self._get_config(), get_context("spawn"))
            yield adapter

    def test_supported_for_uc_table_with_capability(self, adapter):
        relation = DatabricksRelation.create(
            database="catalog",
            schema="schema",
            identifier="table",
            type=DatabricksRelation.Table,
        )
        adapter.behavior.use_describe_as_json_for_relation_metadata = Mock(no_warn=True)
        with patch.object(adapter, "has_capability", return_value=True):
            assert adapter.is_describe_as_json_supported(relation) is True

    def test_not_supported_without_capability(self, adapter):
        relation = DatabricksRelation.create(
            database="catalog",
            schema="schema",
            identifier="table",
            type=DatabricksRelation.Table,
        )
        adapter.behavior.use_describe_as_json_for_relation_metadata = Mock(no_warn=True)
        with patch.object(adapter, "has_capability", return_value=False):
            assert adapter.is_describe_as_json_supported(relation) is False

    def test_not_supported_for_hive_metastore(self, adapter):
        relation = DatabricksRelation.create(
            database="hive_metastore",
            schema="schema",
            identifier="table",
            type=DatabricksRelation.Table,
        )
        adapter.behavior.use_describe_as_json_for_relation_metadata = Mock(no_warn=True)
        with patch.object(adapter, "has_capability", return_value=True):
            assert adapter.is_describe_as_json_supported(relation) is False

    def test_not_supported_for_foreign_table(self, adapter):
        relation = DatabricksRelation.create(
            database="catalog",
            schema="schema",
            identifier="table",
            type=DatabricksRelationType.Foreign,
        )
        adapter.behavior.use_describe_as_json_for_relation_metadata = Mock(no_warn=True)
        with patch.object(adapter, "has_capability", return_value=True):
            assert adapter.is_describe_as_json_supported(relation) is False

    def test_not_supported_when_behavior_flag_disabled(self, adapter):
        relation = DatabricksRelation.create(
            database="catalog",
            schema="schema",
            identifier="table",
            type=DatabricksRelation.Table,
        )
        adapter.behavior.use_describe_as_json_for_relation_metadata = Mock(no_warn=False)
        with patch.object(adapter, "has_capability", return_value=True):
            assert adapter.is_describe_as_json_supported(relation) is False


class TestDescribeRelationMetadataFetchPlanning:
    @pytest.mark.parametrize("json_supported", [False, True])
    @pytest.mark.parametrize("config_state", ["none", "missing", "empty", "declared"])
    @pytest.mark.parametrize("kind", ["incremental", "mv", "st"])
    def test_policy_metadata_fetch_plan(self, kind, config_state, json_supported):
        api, config_type = {
            "incremental": (IncrementalTableAPI, IncrementalTableConfig),
            "mv": (MaterializedViewAPI, MaterializedViewConfig),
            "st": (StreamingTableAPI, StreamingTableConfig),
        }[kind]
        adapter = self._create_adapter(json_supported)
        adapter.fetch_json_metadata.return_value = {"view_text": "select 1"}
        relation = getattr(self, f"_create_{kind}_relation")()
        components = {}
        if config_state in ("empty", "declared"):
            components = {
                "row_filter": RowFilterConfig(
                    function="`cat`.`schema`.`A``b`" if config_state == "declared" else None
                ),
                "column_masks": ColumnMaskConfig(
                    set_column_masks={"id": {"function": "mask"}}
                    if config_state == "declared"
                    else {}
                ),
                "constraints": ConstraintsConfig(
                    set_non_nulls=[], set_constraints=[], contract_enforced=False
                ),
            }
        model_config = None if config_state == "none" else config_type(config=components)
        needs_policy = config_state != "empty"
        with (
            patch.object(
                DatabricksDescribeJsonMetadata, "parse_row_filter", return_value="row_filters"
            ) as parse_filter,
            patch.object(
                DatabricksDescribeJsonMetadata, "parse_column_masks", return_value="column_masks"
            ) as parse_masks,
        ):
            results = api._describe_relation(adapter, relation, model_config)

        macros = self._called_macro_names(adapter)
        assert ("fetch_row_filters" in macros) is (needs_policy and not json_supported)
        assert parse_filter.called is (needs_policy and json_supported)
        assert (results.get("row_filters") is not None) is needs_policy
        if kind == "incremental":
            assert ("fetch_column_masks" in macros) is (needs_policy and not json_supported)
            assert parse_masks.called is (needs_policy and json_supported)
            assert (results.get("column_masks") is not None) is needs_policy
        assert adapter.fetch_json_metadata.called is (
            json_supported and (needs_policy or kind == "mv")
        )
        assert "fetch_tbl_properties" in macros
        assert DESCRIBE_TABLE_EXTENDED_MACRO_NAME in macros
        if kind == "mv":
            assert results["information_schema.views"][0] == (
                "select 1" if json_supported else "view_description"
            )

    @pytest.mark.parametrize("json_supported", [False, True])
    @pytest.mark.parametrize("required", ["row_filter", "column_masks", "constraints"])
    def test_incremental_fetches_only_required_json_components(self, required, json_supported):
        adapter = self._create_adapter(json_supported)
        adapter.fetch_json_metadata.return_value = {}
        relation = self._create_incremental_relation()
        config = IncrementalTableConfig(
            config={
                "row_filter": RowFilterConfig(
                    function="filter" if required == "row_filter" else None
                ),
                "column_masks": ColumnMaskConfig(
                    set_column_masks={"id": {"function": "mask"}}
                    if required == "column_masks"
                    else {}
                ),
                "constraints": ConstraintsConfig(
                    set_non_nulls=[],
                    set_constraints=[],
                    contract_enforced=required == "constraints",
                ),
            }
        )
        parser_names = {
            "row_filters": "parse_row_filter",
            "column_masks": "parse_column_masks",
            "non_null_constraint_columns": "parse_non_null_constraints",
            "primary_key_constraints": "parse_primary_key_constraints",
            "foreign_key_constraints": "parse_foreign_key_constraints",
        }
        with patch.multiple(
            DatabricksDescribeJsonMetadata,
            **{parser: Mock(return_value=result) for result, parser in parser_names.items()},
        ):
            results = IncrementalTableAPI._describe_relation(adapter, relation, config)
            for result, parser in parser_names.items():
                needed = result == {"row_filter": "row_filters"}.get(required, required) or (
                    required == "constraints" and "constraint" in result
                )
                assert (results[result] is not None) is needed
                assert getattr(DatabricksDescribeJsonMetadata, parser).called is (
                    needed and json_supported
                )
        assert adapter.fetch_json_metadata.called is json_supported

    @pytest.mark.parametrize("kind", ["incremental", "mv", "st"])
    def test_undeclared_filter_ignores_multiple_server_filters(self, kind):
        adapter = self._create_adapter()
        execute_macro = adapter.execute_macro.side_effect
        multiple_filters = agate.Table(
            [
                ["cat", "schema", "table", "filter1", "id"],
                ["cat", "schema", "table", "filter2", "id"],
            ],
            column_names=[
                "table_catalog",
                "table_schema",
                "table_name",
                "filter_name",
                "target_columns",
            ],
        )
        with pytest.raises(ValueError, match="Multiple row filters"):
            RowFilterProcessor.from_relation_results({"row_filters": multiple_filters})
        adapter.execute_macro.side_effect = lambda name, kwargs=None: (
            multiple_filters if name == "fetch_row_filters" else execute_macro(name, kwargs)
        )
        api, config_type = {
            "incremental": (IncrementalTableAPI, IncrementalTableConfig),
            "mv": (MaterializedViewAPI, MaterializedViewConfig),
            "st": (StreamingTableAPI, StreamingTableConfig),
        }[kind]
        results = api._describe_relation(
            adapter,
            getattr(self, f"_create_{kind}_relation")(),
            config_type(config={"row_filter": RowFilterConfig()}),
        )
        assert RowFilterProcessor.from_relation_results(results) == RowFilterConfig()

    @staticmethod
    def _create_adapter(describe_as_json_supported: bool = False):
        adapter = Mock()
        adapter.is_describe_as_json_supported.return_value = describe_as_json_supported
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.return_value = (
            "table_tags_result"
        )

        def execute_macro(macro_name, kwargs=None):
            if macro_name == "get_view_description":
                return Mock(rows=[("view_description",)])
            return f"{macro_name}_result"

        adapter.execute_macro.side_effect = execute_macro
        return adapter

    @staticmethod
    def _create_incremental_relation(database="main"):
        return DatabricksRelation.create(
            database=database,
            schema="analytics",
            identifier="my_incremental_model",
            type=DatabricksRelationType.Table,
        )

    @staticmethod
    def _create_view_relation(database="main"):
        return DatabricksRelation.create(
            database=database,
            schema="analytics",
            identifier="my_view_model",
            type=DatabricksRelationType.View,
        )

    @staticmethod
    def _create_mv_relation(database="main"):
        return DatabricksRelation.create(
            database=database,
            schema="analytics",
            identifier="my_mv_model",
            type=DatabricksRelationType.MaterializedView,
        )

    @staticmethod
    def _create_metric_view_relation(database="main"):
        return DatabricksRelation.create(
            database=database,
            schema="analytics",
            identifier="my_metric_view_model",
            type=DatabricksRelationType.MetricView,
        )

    @staticmethod
    def _create_st_relation(database="main"):
        return DatabricksRelation.create(
            database=database,
            schema="analytics",
            identifier="my_st_model",
            type=DatabricksRelationType.StreamingTable,
        )

    @staticmethod
    def _create_incremental_config(
        tags: dict[str, str] | None = None,
        column_tags: dict[str, dict[str, str]] | None = None,
        contract_enforced: bool = True,
    ) -> IncrementalTableConfig:
        return IncrementalTableConfig(
            config={
                TagsProcessor.name: TagsConfig(set_tags=tags or {}),
                ColumnTagsProcessor.name: ColumnTagsConfig(set_column_tags=column_tags or {}),
                ConstraintsProcessor.name: ConstraintsConfig(
                    set_non_nulls=set(),
                    set_constraints=set(),
                    contract_enforced=contract_enforced,
                ),
            }
        )

    @staticmethod
    def _create_view_config(
        tags: dict[str, str] | None = None,
        column_tags: dict[str, dict[str, str]] | None = None,
    ) -> ViewConfig:
        return ViewConfig(
            config={
                TagsProcessor.name: TagsConfig(set_tags=tags or {}),
                ColumnTagsProcessor.name: ColumnTagsConfig(set_column_tags=column_tags or {}),
            }
        )

    @staticmethod
    def _create_mv_config(
        tags: dict[str, str] | None = None,
        column_tags: dict[str, dict[str, str]] | None = None,
    ) -> MaterializedViewConfig:
        return MaterializedViewConfig(
            config={
                TagsProcessor.name: TagsConfig(set_tags=tags or {}),
                ColumnTagsProcessor.name: ColumnTagsConfig(set_column_tags=column_tags or {}),
            }
        )

    @staticmethod
    def _create_st_config(
        tags: dict[str, str] | None = None,
        column_tags: dict[str, dict[str, str]] | None = None,
    ) -> StreamingTableConfig:
        return StreamingTableConfig(
            config={
                TagsProcessor.name: TagsConfig(set_tags=tags or {}),
                ColumnTagsProcessor.name: ColumnTagsConfig(set_column_tags=column_tags or {}),
            }
        )

    @staticmethod
    def _create_metric_view_config(tags: dict[str, str] | None = None) -> MetricViewConfig:
        return MetricViewConfig(config={TagsProcessor.name: TagsConfig(set_tags=tags or {})})

    @staticmethod
    def _called_macro_names(adapter: Mock) -> list[str]:
        return [call.args[0] for call in adapter.execute_macro.call_args_list]

    def test_incremental_describe_relation_skips_both_tag_queries_without_tags(self):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()
        relation_config = self._create_incremental_config()

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names
        assert "fetch_tbl_properties" in called_macro_names
        assert DESCRIBE_TABLE_EXTENDED_MACRO_NAME in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_incremental_describe_relation_fetches_only_table_tags_when_present(self):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()
        relation_config = self._create_incremental_config(tags={"classification": "internal"})

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_called_once_with(
            "main.analytics.my_incremental_model"
        )

    def test_incremental_describe_relation_fetches_table_tags_from_project_level_cascade(self):
        # Project-level databricks_tags cascade onto a model that doesn't declare
        # its own.
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()

        model = Mock()
        model.config.extra = {"databricks_tags": {"team": "platform"}}
        relation_config = IncrementalTableConfig(
            config={
                TagsProcessor.name: TagsProcessor.from_relation_config(model),
                ColumnTagsProcessor.name: ColumnTagsConfig(set_column_tags={}),
            }
        )

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names

    def test_incremental_describe_relation_fetches_only_column_tags_when_present(self):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()
        relation_config = self._create_incremental_config(
            column_tags={"id": {"classification": "internal"}}
        )

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_incremental_describe_relation_fetches_both_tag_queries_when_both_present(self):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()
        relation_config = self._create_incremental_config(
            tags={"classification": "internal"},
            column_tags={"id": {"classification": "internal"}},
        )

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" in called_macro_names

    def test_incremental_describe_relation_fetches_tag_queries_when_relation_config_is_none(self):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()

        results = IncrementalTableAPI._describe_relation(adapter, relation, None)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" in called_macro_names
        assert "fetch_non_null_constraint_columns" in called_macro_names
        assert "fetch_primary_key_constraints" in called_macro_names
        assert "fetch_foreign_key_constraints" in called_macro_names

    def test_incremental_describe_relation_skips_constraint_queries_without_enforced_contract(
        self,
    ):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()
        relation_config = self._create_incremental_config(contract_enforced=False)

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["non_null_constraint_columns"] is None
        assert results["primary_key_constraints"] is None
        assert results["foreign_key_constraints"] is None
        assert results["column_masks"] == "fetch_column_masks_result"
        assert results["row_filters"] == "fetch_row_filters_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_non_null_constraint_columns" not in called_macro_names
        assert "fetch_primary_key_constraints" not in called_macro_names
        assert "fetch_foreign_key_constraints" not in called_macro_names

    def test_incremental_describe_relation_fetches_constraint_queries_with_enforced_contract(self):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation()
        relation_config = self._create_incremental_config(contract_enforced=True)

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["non_null_constraint_columns"] == "fetch_non_null_constraint_columns_result"
        assert results["primary_key_constraints"] == "fetch_primary_key_constraints_result"
        assert results["foreign_key_constraints"] == "fetch_foreign_key_constraints_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_non_null_constraint_columns" in called_macro_names
        assert "fetch_primary_key_constraints" in called_macro_names
        assert "fetch_foreign_key_constraints" in called_macro_names

    def test_incremental_describe_relation_skips_tag_queries_for_hive_metastore(self):
        adapter = self._create_adapter()
        relation = self._create_incremental_relation(database="hive_metastore")
        relation_config = self._create_incremental_config(
            tags={"classification": "internal"},
            column_tags={"id": {"classification": "internal"}},
        )

        results = IncrementalTableAPI._describe_relation(adapter, relation, relation_config)

        assert "table_tags" not in results
        assert "information_schema.column_tags" not in results
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names
        assert "fetch_tbl_properties" in called_macro_names
        assert DESCRIBE_TABLE_EXTENDED_MACRO_NAME in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_view_describe_relation_skips_tag_query_without_tags(self):
        adapter = self._create_adapter()
        relation = self._create_view_relation()
        relation_config = self._create_view_config()

        results = ViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "get_view_description" in called_macro_names
        assert "fetch_tbl_properties" in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_view_describe_relation_fetches_tag_query_when_tags_present(self):
        adapter = self._create_adapter()
        relation = self._create_view_relation()
        relation_config = self._create_view_config(tags={"classification": "internal"})

        results = ViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "get_view_description" in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_called_once_with(
            "main.analytics.my_view_model"
        )

    def test_view_describe_relation_raises_for_hive_metastore_table_tags(self):
        adapter = self._create_adapter()
        relation = self._create_view_relation(database="hive_metastore")
        relation_config = self._create_view_config(tags={"classification": "internal"})

        with pytest.raises(DbtRuntimeError, match="Tags are only supported for Unity Catalog"):
            ViewAPI._describe_relation(adapter, relation, relation_config)

        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_mv_describe_relation_raises_for_hive_metastore_table_tags(self):
        adapter = self._create_adapter()
        relation = self._create_mv_relation(database="hive_metastore")
        relation_config = self._create_mv_config(tags={"classification": "internal"})

        with pytest.raises(DbtRuntimeError, match="Tags are only supported for Unity Catalog"):
            MaterializedViewAPI._describe_relation(adapter, relation, relation_config)

        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_metric_view_describe_relation_raises_for_hive_metastore_table_tags(self):
        adapter = self._create_adapter()
        relation = self._create_metric_view_relation(database="hive_metastore")
        relation_config = self._create_metric_view_config(tags={"classification": "internal"})

        with pytest.raises(DbtRuntimeError, match="Tags are only supported for Unity Catalog"):
            MetricViewAPI._describe_relation(adapter, relation, relation_config)

        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_get_table_tags_raises_for_hive_metastore(self):
        adapter = self._create_adapter()
        relation = self._create_view_relation(database="hive_metastore")

        with pytest.raises(DbtRuntimeError, match="Tags are only supported for Unity Catalog"):
            ViewAPI._get_table_tags(adapter, relation)

        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_get_table_tags_treats_missing_database_as_hive_metastore(self):
        adapter = self._create_adapter()
        relation = DatabricksRelation.create(
            schema="analytics",
            identifier="my_view_model",
            type=DatabricksRelationType.View,
        )

        with pytest.raises(DbtRuntimeError, match="Tags are only supported for Unity Catalog"):
            ViewAPI._get_table_tags(adapter, relation)

        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_get_table_tags_raises_without_fully_qualified_relation(self):
        adapter = self._create_adapter()
        relation = DatabricksRelation.create(
            database="main",
            schema="analytics",
            type=DatabricksRelationType.View,
        )

        with pytest.raises(DbtRuntimeError, match="fully qualified relation name"):
            ViewAPI._get_table_tags(adapter, relation)

        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_get_table_tags_falls_back_to_information_schema_when_api_unavailable(self):
        adapter = self._create_adapter()
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.return_value = None
        relation = self._create_view_relation()
        adapter.execute_macro.side_effect = None
        adapter.execute_macro.return_value = agate.Table(
            [["classification", "internal"], ["key_only", None]],
            ["tag_name", "tag_value"],
            [agate.Text(), agate.Text()],
        )

        tags = ViewAPI._get_table_tags(adapter, relation)

        assert tags == {"classification": "internal", "key_only": ""}
        adapter.execute_macro.assert_called_once_with("fetch_tags", kwargs={"relation": relation})

    def test_get_table_tags_skips_information_schema_when_api_returns_tags(self):
        adapter = self._create_adapter()
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.return_value = {}

        assert ViewAPI._get_table_tags(adapter, self._create_view_relation()) == {}
        assert "fetch_tags" not in self._called_macro_names(adapter)

    def test_view_describe_relation_skips_column_tag_query_without_tags(self):
        adapter = self._create_adapter()
        relation = self._create_view_relation()
        relation_config = self._create_view_config()

        results = ViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_column_tags" not in called_macro_names

    def test_view_describe_relation_fetches_column_tag_query_when_present(self):
        adapter = self._create_adapter()
        relation = self._create_view_relation()
        relation_config = self._create_view_config(
            column_tags={"id": {"classification": "internal"}}
        )

        results = ViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_column_tags" in called_macro_names

    def test_view_describe_relation_fetches_column_tags_when_relation_config_is_none(self):
        adapter = self._create_adapter()
        relation = self._create_view_relation()

        results = ViewAPI._describe_relation(adapter, relation, None)

        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_column_tags" in called_macro_names

    def test_mv_describe_relation_skips_tag_query_without_tags(self):
        adapter = self._create_adapter()
        relation = self._create_mv_relation()
        relation_config = self._create_mv_config()

        results = MaterializedViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names
        assert "get_view_description" in called_macro_names
        assert "fetch_tbl_properties" in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_mv_describe_relation_fetches_tag_query_when_tags_present(self):
        adapter = self._create_adapter()
        relation = self._create_mv_relation()
        relation_config = self._create_mv_config(tags={"classification": "internal"})

        results = MaterializedViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names
        assert "get_view_description" in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_called_once_with(
            "main.analytics.my_mv_model"
        )

    def test_metric_view_describe_relation_fetches_table_tags_from_api(self):
        adapter = self._create_adapter()
        relation = self._create_metric_view_relation()
        relation_config = self._create_metric_view_config(tags={"classification": "internal"})

        results = MetricViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert "fetch_tags" not in self._called_macro_names(adapter)
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_called_once_with(
            "main.analytics.my_metric_view_model"
        )

    def test_metric_view_describe_relation_skips_table_tag_api_without_tags(self):
        adapter = self._create_adapter()
        relation = self._create_metric_view_relation()
        relation_config = self._create_metric_view_config()

        results = MetricViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_not_called()

    def test_mv_describe_relation_fetches_only_column_tags_when_present(self):
        adapter = self._create_adapter()
        relation = self._create_mv_relation()
        relation_config = self._create_mv_config(column_tags={"id": {"classification": "internal"}})

        results = MaterializedViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" in called_macro_names

    def test_mv_describe_relation_fetches_both_tag_queries_when_both_present(self):
        adapter = self._create_adapter()
        relation = self._create_mv_relation()
        relation_config = self._create_mv_config(
            tags={"classification": "internal"},
            column_tags={"id": {"classification": "internal"}},
        )

        results = MaterializedViewAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"

    def test_mv_describe_relation_fetches_tag_queries_when_relation_config_is_none(self):
        adapter = self._create_adapter()
        relation = self._create_mv_relation()

        results = MaterializedViewAPI._describe_relation(adapter, relation, None)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"

    def test_st_describe_relation_skips_tag_query_without_tags(self):
        adapter = self._create_adapter()
        relation = self._create_st_relation()
        relation_config = self._create_st_config()

        results = StreamingTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names
        assert "fetch_tbl_properties" in called_macro_names
        assert DESCRIBE_TABLE_EXTENDED_MACRO_NAME in called_macro_names

    def test_st_describe_relation_fetches_tag_query_when_tags_present(self):
        adapter = self._create_adapter()
        relation = self._create_st_relation()
        relation_config = self._create_st_config(tags={"classification": "internal"})

        results = StreamingTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] is None
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" not in called_macro_names
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.assert_called_once_with(
            "main.analytics.my_st_model"
        )

    def test_st_describe_relation_preserves_tags_through_processor(self):
        adapter = self._create_adapter()
        relation = self._create_st_relation()
        relation_config = self._create_st_config(tags={"classification": "internal"})
        adapter.connections.api_client.entity_tag_assignments.list_table_tags.return_value = {
            "classification": "internal",
            "key_only": None,
        }

        results = StreamingTableAPI._describe_relation(adapter, relation, relation_config)

        assert TagsProcessor.from_relation_results(results) == TagsConfig(
            set_tags={"classification": "internal", "key_only": ""}
        )
        assert "fetch_tags" not in self._called_macro_names(adapter)

    def test_st_describe_relation_fetches_only_column_tags_when_present(self):
        adapter = self._create_adapter()
        relation = self._create_st_relation()
        relation_config = self._create_st_config(column_tags={"id": {"classification": "internal"}})

        results = StreamingTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] is None
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" in called_macro_names

    def test_st_describe_relation_fetches_both_tag_queries_when_both_present(self):
        adapter = self._create_adapter()
        relation = self._create_st_relation()
        relation_config = self._create_st_config(
            tags={"classification": "internal"},
            column_tags={"id": {"classification": "internal"}},
        )

        results = StreamingTableAPI._describe_relation(adapter, relation, relation_config)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"

    def test_st_describe_relation_fetches_tags_when_relation_config_is_none(self):
        adapter = self._create_adapter()
        relation = self._create_st_relation()

        results = StreamingTableAPI._describe_relation(adapter, relation, None)

        assert results["table_tags"] == "table_tags_result"
        assert results["information_schema.column_tags"] == "fetch_column_tags_result"
        called_macro_names = self._called_macro_names(adapter)
        assert "fetch_tags" not in called_macro_names
        assert "fetch_column_tags" in called_macro_names


class TestManagedIcebergBehaviorFlag(DatabricksAdapterBase):
    @pytest.fixture
    def adapter(self):
        with patch("dbt.adapters.databricks.connections.DatabricksConnectionManager"):
            adapter = DatabricksAdapter(self._get_config(), get_context("spawn"))
            adapter.get_relation = Mock()
            adapter.get_relation.return_value = None
            adapter.compare_dbr_version = Mock(return_value=1)
            return adapter

    @pytest.fixture
    def mock_config(self):
        config = Mock()
        config.get.side_effect = lambda key, default=None: {
            "tblproperties": {},
            "materialized": "table",
        }.get(key, default)
        config.model = Mock()
        return config

    @pytest.fixture
    def unity_catalog_relation(self):
        return DatabricksCatalogRelation(
            catalog_type=constants.UNITY_CATALOG_TYPE,
            catalog_name="test_catalog",
            table_format=constants.ICEBERG_TABLE_FORMAT,
            file_format=constants.DELTA_FILE_FORMAT,
        )

    @pytest.fixture
    def unity_catalog_relation_managed_iceberg_relation(self):
        return DatabricksCatalogRelation(
            catalog_type=constants.UNITY_CATALOG_TYPE,
            catalog_name="test_catalog",
            table_format=constants.ICEBERG_TABLE_FORMAT,
            file_format=constants.PARQUET_FILE_FORMAT,
        )

    @pytest.fixture
    def hive_catalog_relation(self):
        return DatabricksCatalogRelation(
            catalog_type=constants.HIVE_METASTORE_CATALOG_TYPE,
            catalog_name="hive_metastore",
            table_format=constants.ICEBERG_TABLE_FORMAT,
            file_format=constants.DELTA_FILE_FORMAT,
        )

    def test_is_uniform_with_managed_iceberg_returns_false(
        self, adapter, mock_config, unity_catalog_relation_managed_iceberg_relation
    ):
        """Test that is_uniform returns False for managed Iceberg tables in Unity Catalog.

        Native managed Iceberg tables don't use UniForm (Delta with Iceberg compatibility),
        so they shouldn't get Delta table properties added."""
        adapter.behavior.use_managed_iceberg.setting = True
        adapter.build_catalog_relation = Mock(
            return_value=unity_catalog_relation_managed_iceberg_relation
        )
        adapter.has_capability = Mock(return_value=True)  # Has iceberg capability

        result = adapter.is_uniform(mock_config)
        assert result is False

    def test_is_uniform_with_uniform_iceberg_returns_true(
        self, adapter, mock_config, unity_catalog_relation
    ):
        """Test that is_uniform returns True for UniForm Iceberg tables"""
        adapter.behavior.use_managed_iceberg.setting = False  # Default
        adapter.build_catalog_relation = Mock(return_value=unity_catalog_relation)
        adapter.has_capability = Mock(return_value=True)  # Has iceberg capability

        result = adapter.is_uniform(mock_config)
        assert result is True

    def test_is_uniform_with_non_iceberg_returns_false(self, adapter, mock_config):
        """Test that is_uniform returns False for non-Iceberg tables"""
        non_iceberg_relation = DatabricksCatalogRelation(
            catalog_type=constants.UNITY_CATALOG_TYPE,
            table_format=constants.DEFAULT_TABLE_FORMAT,  # Not Iceberg
            file_format=constants.DELTA_FILE_FORMAT,
        )
        adapter.build_catalog_relation = Mock(return_value=non_iceberg_relation)

        result = adapter.is_uniform(mock_config)
        assert result is False

    def test_is_uniform_with_managed_iceberg_hive_metastore_error(
        self, adapter, mock_config, hive_catalog_relation
    ):
        """Test that is_uniform raises error for managed Iceberg with Hive Metastore"""
        adapter.behavior.use_managed_iceberg.setting = True
        adapter.build_catalog_relation = Mock(return_value=hive_catalog_relation)
        adapter.has_capability = Mock(return_value=True)  # Has iceberg capability

        with pytest.raises(
            DbtConfigError, match="Managed Iceberg tables are only supported in Unity Catalog"
        ):
            adapter.is_uniform(mock_config)

    def test_is_uniform_with_old_dbr_version_error(
        self, adapter, mock_config, unity_catalog_relation
    ):
        """Test that is_uniform raises error for insufficient DBR version"""
        adapter.behavior.use_managed_iceberg.setting = False
        adapter.build_catalog_relation = Mock(return_value=unity_catalog_relation)
        adapter.has_capability = Mock(return_value=False)  # No ICEBERG capability

        with pytest.raises(DbtConfigError, match="iceberg requires DBR 14\\.3\\+"):
            adapter.is_uniform(mock_config)

    def test_is_uniform_with_invalid_materialization_error(
        self, adapter, mock_config, unity_catalog_relation
    ):
        """Test that is_uniform raises error for invalid materialization"""
        adapter.behavior.use_managed_iceberg.setting = False
        adapter.build_catalog_relation = Mock(return_value=unity_catalog_relation)
        adapter.has_capability = Mock(return_value=True)  # Has iceberg capability
        mock_config.get.side_effect = lambda key: "view" if key == "materialized" else None

        with pytest.raises(
            DbtConfigError, match="When table_format is 'iceberg', materialized must be"
        ):
            adapter.is_uniform(mock_config)


class TestMaterializationV2BehaviorFlag(DatabricksAdapterBase):
    """The `use_materialization_v2` deprecation warning must not fire on every dbt run."""

    @pytest.fixture
    def adapter(self):
        with patch("dbt.adapters.databricks.connections.DatabricksConnectionManager"):
            return DatabricksAdapter(self._get_config(), get_context("spawn"))

    @pytest.mark.parametrize("flag_value", [False, True])
    def test_get_behavior_flag_no_warn_does_not_fire_event(self, adapter, flag_value):
        """The helper must return the flag value without firing
        BehaviorChangeEvent for `use_materialization_v2`, regardless of value."""
        adapter.behavior.use_materialization_v2.setting = flag_value

        caught = []

        def record(event_msg):
            if (
                event_msg.info.name == "BehaviorChangeEvent"
                and event_msg.data.flag_name == "use_materialization_v2"
            ):
                caught.append(event_msg)

        add_callback_to_manager(record)

        result = adapter.get_behavior_flag_no_warn("use_materialization_v2")

        assert result == flag_value
        assert caught == [], (
            "get_behavior_flag_no_warn must not fire BehaviorChangeEvent for "
            f"use_materialization_v2 (fired {len(caught)} times)"
        )


class TestDebugEmitSpogBlock:
    """Verify debug_emit_spog_block surfaces SPOG status diagnostics."""

    def test_spog_host_with_capable_deps(self):
        from dbt.adapters.databricks.impl import DatabricksAdapter
        from dbt.adapters.databricks.spog.probe import HostMetadata

        with (
            patch(
                "dbt.adapters.databricks.spog.probe.probe_host",
                return_value=HostMetadata(host_type="unified", account_id="acct"),
            ),
            patch("dbt.adapters.databricks.impl.connector_supports_spog", return_value=True),
            patch("dbt.adapters.databricks.impl.sdk_supports_workspace_id", return_value=True),
            patch("dbt.adapters.databricks.impl.logger") as mock_logger,
        ):
            DatabricksAdapter.debug_emit_spog_block(
                host="spog.example.com",
                http_path="/sql/1.0/warehouses/abc?o=6436897454825492",
            )

        joined = " ".join(call.args[0] for call in mock_logger.info.call_args_list)
        assert "SPOG host" in joined
        assert "yes" in joined
        assert "6436897454825492" in joined
        assert "supported" in joined
        assert "NOT supported" not in joined

    def test_non_spog_host(self):
        from dbt.adapters.databricks.impl import DatabricksAdapter
        from dbt.adapters.databricks.spog.probe import HostMetadata

        with (
            patch(
                "dbt.adapters.databricks.spog.probe.probe_host",
                return_value=HostMetadata(host_type="workspace"),
            ),
            patch("dbt.adapters.databricks.impl.connector_supports_spog", return_value=True),
            patch("dbt.adapters.databricks.impl.sdk_supports_workspace_id", return_value=True),
            patch("dbt.adapters.databricks.impl.logger") as mock_logger,
        ):
            DatabricksAdapter.debug_emit_spog_block(
                host="legacy.example.com",
                http_path="/sql/1.0/warehouses/abc",
            )
        joined = " ".join(call.args[0] for call in mock_logger.info.call_args_list)
        # 'no' for the SPOG host line
        assert "SPOG host" in joined and "no" in joined

    def test_spog_host_with_old_connector_flags_unsupported(self):
        from dbt.adapters.databricks.impl import DatabricksAdapter
        from dbt.adapters.databricks.spog.probe import HostMetadata

        with (
            patch(
                "dbt.adapters.databricks.spog.probe.probe_host",
                return_value=HostMetadata(host_type="unified"),
            ),
            patch("dbt.adapters.databricks.impl.connector_supports_spog", return_value=False),
            patch("dbt.adapters.databricks.impl.sdk_supports_workspace_id", return_value=True),
            patch("dbt.adapters.databricks.impl.logger") as mock_logger,
        ):
            DatabricksAdapter.debug_emit_spog_block(
                host="spog.example.com",
                http_path="/sql/1.0/warehouses/abc?o=64",
            )
        joined = " ".join(call.args[0] for call in mock_logger.info.call_args_list)
        assert "NOT supported" in joined

    def test_no_op_on_empty_host(self):
        from dbt.adapters.databricks.impl import DatabricksAdapter

        with (
            patch("dbt.adapters.databricks.spog.probe.probe_host") as mock_probe,
            patch("dbt.adapters.databricks.impl.logger") as mock_logger,
        ):
            DatabricksAdapter.debug_emit_spog_block(host="", http_path="")
        mock_probe.assert_not_called()
        mock_logger.info.assert_not_called()
