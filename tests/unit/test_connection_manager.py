import threading
import time
from multiprocessing import get_context
from unittest.mock import Mock, patch

import pytest
from dbt.adapters.contracts.connection import ConnectionState

from dbt.adapters.databricks.connections import (
    MAX_SESSION_IDLE_SECONDS,
    DatabricksConnectionManager,
    DatabricksDBTConnection,
)
from dbt.adapters.databricks.credentials import DatabricksCredentials
from dbt.adapters.databricks.dbr_capabilities import DBRCapabilities, DBRCapability
from dbt.adapters.databricks.utils import is_cluster_http_path


class TestDatabricksConnectionManager:
    def test_is_cluster_with_warehouse_path_no_cluster_id(self):
        """Test is_cluster() returns False for warehouse path with no cluster_id"""
        # Create a minimal connection manager with mock config
        mock_config = Mock()
        connection_manager = DatabricksConnectionManager(mock_config, get_context("spawn"))

        # Mock the connection
        mock_connection = Mock(spec=DatabricksDBTConnection)
        mock_connection.credentials = Mock(spec=DatabricksCredentials)
        mock_connection.credentials.cluster_id = None
        mock_connection.http_path = "sql/1.0/warehouses/abc123def456"

        with patch.object(
            connection_manager, "get_thread_connection", return_value=mock_connection
        ):
            assert connection_manager.is_cluster() is False

    def test_is_cluster_with_cluster_id_overrides_path(self):
        """Test is_cluster() returns False even when cluster_id is provided"""
        # Create a minimal connection manager with mock config
        mock_config = Mock()
        connection_manager = DatabricksConnectionManager(mock_config, get_context("spawn"))

        # Mock the connection with cluster_id set (overriding warehouse path)
        mock_connection = Mock(spec=DatabricksDBTConnection)
        mock_connection.credentials = Mock(spec=DatabricksCredentials)
        mock_connection.credentials.cluster_id = "cluster-123"
        mock_connection.http_path = "sql/1.0/warehouses/abc123def456"

        with patch.object(
            connection_manager, "get_thread_connection", return_value=mock_connection
        ):
            assert connection_manager.is_cluster() is False

    def test_is_cluster_http_path_function_warehouse_path(self):
        assert is_cluster_http_path("sql/1.0/warehouses/abc123def456", None) is False

    def test_is_cluster_http_path_function_cluster_path(self):
        assert is_cluster_http_path("sql/protocolv1/o/1234567890123456/", None) is True

    def test_is_cluster_http_path_function_cluster_id_overrides(self):
        assert is_cluster_http_path("sql/1.0/warehouses/abc123def456", "cluster-123") is False

    @patch("dbt.adapters.databricks.connections.DatabricksHandle.from_connection_args")
    @patch("dbt.adapters.databricks.connections.SqlUtils.prepare_connection_arguments")
    def test_open_calls_is_cluster_http_path_for_warehouse(
        self, mock_prepare_args, mock_from_connection_args
    ):
        """
        Test that open() method calls is_cluster_http_path with correct arguments for warehouse
        """
        # Create a minimal connection manager with mock config
        mock_config = Mock()
        connection_manager = DatabricksConnectionManager(mock_config, get_context("spawn"))

        # Mock the connection with proper timeout values
        mock_connection = Mock(spec=DatabricksDBTConnection)
        mock_connection.credentials = Mock(spec=DatabricksCredentials)
        mock_connection.credentials.cluster_id = None
        mock_connection.credentials.connect_retries = 1
        mock_connection.credentials.connect_timeout = 10
        mock_connection.credentials.query_tags = None
        mock_connection.credentials.compute = None  # default for real DatabricksCredentials
        mock_connection.credentials.host = "example.cloud.databricks.com"
        mock_connection.http_path = "sql/protocolv1/o/abc123def456"
        mock_connection.credentials.authenticate.return_value = Mock()
        mock_connection._query_header_context = None

        # Mock the handle creation
        mock_handle = Mock()
        mock_handle.session_id = "test_session"
        mock_from_connection_args.return_value = mock_handle

        mock_prepare_args.return_value = {}

        # Call open method
        connection_manager.open(mock_connection)

        # Verify that from_connection_args was called with is_cluster=False (warehouse path)
        mock_from_connection_args.assert_called_once()
        args, kwargs = mock_from_connection_args.call_args
        # Second argument (is_cluster) should be True for warehouse path with cluster_id
        assert args[1] is True


class TestCacheDbr:
    """Unit tests for _cache_dbr_capabilities."""

    HTTP_PATH = "sql/protocolv1/o/1234567890123456/cluster-abc"

    @pytest.fixture(autouse=True)
    def clear_cache(self):
        DatabricksConnectionManager._dbr_capabilities_cache = {}
        yield
        DatabricksConnectionManager._dbr_capabilities_cache = {}

    @patch.object(DatabricksConnectionManager, "_query_dbr_version", return_value=None)
    def test_does_not_write_to_cache_when_version_is_none(self, mock_query):
        """Regression for #1398: a None version query result must not poison the cache."""
        creds = Mock(spec=DatabricksCredentials)
        creds.cluster_id = None

        DatabricksConnectionManager._cache_dbr_capabilities(creds, self.HTTP_PATH)

        assert self.HTTP_PATH not in DatabricksConnectionManager._dbr_capabilities_cache
        mock_query.assert_called_once_with(creds, self.HTTP_PATH)

    @patch.object(DatabricksConnectionManager, "_query_dbr_version", return_value=(15, 4))
    def test_writes_to_cache_when_version_is_known(self, mock_query):
        """When the version query succeeds, capabilities are cached correctly."""
        creds = Mock(spec=DatabricksCredentials)
        creds.cluster_id = None

        DatabricksConnectionManager._cache_dbr_capabilities(creds, self.HTTP_PATH)

        mock_query.assert_called_once_with(creds, self.HTTP_PATH)
        caps = DatabricksConnectionManager._dbr_capabilities_cache.get(self.HTTP_PATH)
        assert caps is not None
        assert caps.dbr_version == (15, 4)
        assert not caps.is_sql_warehouse
        assert caps.has_capability(DBRCapability.ICEBERG)

    @patch.object(DatabricksConnectionManager, "_query_dbr_version", return_value=(15, 4))
    def test_skips_write_when_already_cached(self, mock_query):
        """If the path is already in cache, the version query is never made."""
        creds = Mock(spec=DatabricksCredentials)
        creds.cluster_id = None
        existing = DBRCapabilities(dbr_version=(14, 3), is_sql_warehouse=False)
        DatabricksConnectionManager._dbr_capabilities_cache[self.HTTP_PATH] = existing

        DatabricksConnectionManager._cache_dbr_capabilities(creds, self.HTTP_PATH)

        mock_query.assert_not_called()
        assert DatabricksConnectionManager._dbr_capabilities_cache[self.HTTP_PATH] is existing

    def test_retry_succeeds_after_transient_failure(self):
        """Regression for #1398: after a transient None result, the next call must re-query."""
        creds = Mock(spec=DatabricksCredentials)
        creds.cluster_id = None

        with patch.object(DatabricksConnectionManager, "_query_dbr_version", return_value=None):
            DatabricksConnectionManager._cache_dbr_capabilities(creds, self.HTTP_PATH)

        with patch.object(DatabricksConnectionManager, "_query_dbr_version", return_value=(16, 2)):
            DatabricksConnectionManager._cache_dbr_capabilities(creds, self.HTTP_PATH)

        caps = DatabricksConnectionManager._dbr_capabilities_cache.get(self.HTTP_PATH)
        assert caps is not None
        assert caps.dbr_version == (16, 2)
        assert caps.has_capability(DBRCapability.ICEBERG)


class TestOpenSpogIntegration:
    """Verify DatabricksConnectionManager.open() invokes check_spog_preconditions."""

    def test_passes_all_http_paths_to_check(self):
        captured = {}

        def fake_check(*, host, http_paths):
            captured["host"] = host
            captured["http_paths"] = list(http_paths)
            return None

        with (
            patch(
                "dbt.adapters.databricks.connections.check_spog_preconditions",
                side_effect=fake_check,
            ),
            patch("dbt.adapters.databricks.connections.DatabricksHandle.from_connection_args"),
            patch(
                "dbt.adapters.databricks.connections.SqlUtils.prepare_connection_arguments",
                return_value={},
            ),
            patch(
                "dbt.adapters.databricks.connections.QueryConfigUtils.get_merged_query_tags",
                return_value={},
            ),
        ):
            fake_conn = Mock()
            fake_conn.state = "init"
            fake_conn.credentials = Mock(spec=DatabricksCredentials)
            fake_conn.credentials.host = "spog.example.com"
            fake_conn.credentials.http_path = "/sql/1.0/warehouses/default?o=64"
            fake_conn.credentials.compute = {"extra": {"http_path": "/sql/1.0/warehouses/alt?o=64"}}
            fake_conn.credentials.connect_timeout = None
            fake_conn.credentials.connect_retries = 1
            fake_conn.credentials.retry_all = False
            fake_conn.credentials.cluster_id = None
            fake_conn.credentials.authenticate = Mock(return_value=Mock())
            fake_conn.http_path = "/sql/1.0/warehouses/default?o=64"
            fake_conn._query_header_context = None

            DatabricksConnectionManager.open(fake_conn)

        assert captured["host"] == "spog.example.com"
        assert "/sql/1.0/warehouses/default?o=64" in captured["http_paths"]
        assert "/sql/1.0/warehouses/alt?o=64" in captured["http_paths"]


class TestRelease:
    def test_release_does_not_hold_lock_while_closing(self):
        connection_manager = DatabricksConnectionManager(Mock(), get_context("spawn"))
        conn = Mock(spec=DatabricksDBTConnection)
        connection_manager.set_thread_connection(conn)
        other_thread_got_lock = []

        def close_while_other_thread_takes_lock(_):
            def take_lock():
                acquired = connection_manager.lock.acquire(timeout=5)
                if acquired:
                    connection_manager.lock.release()
                other_thread_got_lock.append(acquired)

            other = threading.Thread(target=take_lock)
            other.start()
            other.join()

        with patch.object(
            DatabricksConnectionManager,
            "close",
            side_effect=close_while_other_thread_takes_lock,
        ) as mock_close:
            connection_manager.release()

        mock_close.assert_called_once_with(conn)
        assert other_thread_got_lock == [True]
        assert connection_manager.get_if_exists() is None

    def test_release_without_connection_is_noop(self):
        connection_manager = DatabricksConnectionManager(Mock(), get_context("spawn"))

        with patch.object(DatabricksConnectionManager, "close") as mock_close:
            connection_manager.release()

        mock_close.assert_not_called()


class TestReuseSessions:
    CLUSTER = "sql/protocolv1/o/1/cluster-a"

    @pytest.fixture
    def creds(self):
        creds = Mock(spec=DatabricksCredentials)
        creds.reuse_sessions = True
        creds.cluster_id = None
        creds.http_path = self.CLUSTER
        creds.compute = {"other": {"http_path": "sql/protocolv1/o/1/cluster-b"}}
        return creds

    @pytest.fixture
    def manager(self, creds):
        manager = DatabricksConnectionManager(Mock(credentials=creds), get_context("spawn"))
        with patch.object(DatabricksConnectionManager, "_cache_dbr_capabilities"):
            yield manager

    @staticmethod
    def run_node(manager, name, compute=None):
        context = Mock(config=Mock(extra={}, materialized="table"))
        context.config.get = {"databricks_compute": compute}.get
        conn = manager.set_connection_name(name, context)
        if conn.state != ConnectionState.OPEN:
            conn.handle = Mock(last_used=time.monotonic())
            conn.state = ConnectionState.OPEN
        return conn.handle

    def test_next_node_on_thread_reuses_session(self, manager):
        first = self.run_node(manager, "a")
        manager.release()
        second = self.run_node(manager, "b")

        assert second is first
        first.close.assert_not_called()
        assert manager.get_thread_connection().name == "b"

    @pytest.mark.parametrize(
        "http_path, reuse_sessions",
        [(CLUSTER, False), ("sql/1.0/warehouses/abc", True)],
        ids=["not_opted_in", "sql_warehouse"],
    )
    def test_release_closes_session(self, manager, creds, http_path, reuse_sessions):
        creds.http_path = http_path
        creds.reuse_sessions = reuse_sessions
        handle = self.run_node(manager, "a")
        manager.release()

        handle.close.assert_called_once()
        assert manager.get_if_exists() is None

    def test_failed_node_closes_session(self, manager):
        handle = self.run_node(manager, "a")
        manager.release(keep_session=False)

        handle.close.assert_called_once()
        assert manager.get_if_exists() is None

    def test_idle_session_is_replaced(self, manager):
        first = self.run_node(manager, "a")
        manager.release()
        first.last_used -= MAX_SESSION_IDLE_SECONDS + 1

        assert self.run_node(manager, "b") is not first
        first.close.assert_called_once()

    def test_node_on_other_compute_gets_its_own_session(self, manager):
        first = self.run_node(manager, "a")
        manager.release()

        assert self.run_node(manager, "b", compute="other") is not first
        first.close.assert_called_once()
        assert manager.get_thread_connection().http_path.endswith("cluster-b")

    def test_cleanup_closes_sessions_kept_by_other_threads(self, manager):
        handles = []

        def work():
            handles.append(self.run_node(manager, "a"))
            manager.release()

        worker = threading.Thread(target=work)
        worker.start()
        worker.join()
        manager.cleanup_all()

        handles[0].close.assert_called_once()
        assert not manager.thread_connections
