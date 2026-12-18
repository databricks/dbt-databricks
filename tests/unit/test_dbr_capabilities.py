"""
Unit tests for the DBR capability system.
"""

import pytest

from dbt.adapters.databricks.dbr_capabilities import (
    CapabilitySpec,
    DBRCapabilities,
    DBRCapability,
)


class TestDBRCapabilities:
    """Test the DBR capability system."""

    def test_capability_enum_values(self):
        """Test that all capabilities have the expected values."""
        assert DBRCapability.COMMENT_ON_COLUMN.value == "comment_on_column"
        assert (
            DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON.value == "describe_table_extended_as_json"
        )
        assert DBRCapability.ICEBERG.value == "iceberg"
        assert DBRCapability.INSERT_BY_NAME.value == "insert_by_name"
        assert DBRCapability.JSON_COLUMN_METADATA.value == "json_column_metadata"
        assert DBRCapability.REPLACE_ON.value == "replace_on"
        assert DBRCapability.STREAMING_TABLE_JSON_METADATA.value == "streaming_table_json_metadata"
        assert DBRCapability.TIMESTAMPDIFF.value == "timestampdiff"

    def test_old_dbr_version(self):
        """Test capabilities with old DBR version."""
        capabilities = DBRCapabilities(dbr_version=(10, 0))

        # Should not have newer features
        assert not capabilities.has_capability(DBRCapability.COMMENT_ON_COLUMN)
        assert not capabilities.has_capability(DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON)
        assert not capabilities.has_capability(DBRCapability.ICEBERG)
        assert not capabilities.has_capability(DBRCapability.INSERT_BY_NAME)
        assert not capabilities.has_capability(DBRCapability.JSON_COLUMN_METADATA)
        assert not capabilities.has_capability(DBRCapability.REPLACE_ON)
        assert not capabilities.has_capability(DBRCapability.STREAMING_TABLE_JSON_METADATA)
        assert not capabilities.has_capability(DBRCapability.TIMESTAMPDIFF)

    def test_modern_dbr_version(self):
        """Test capabilities with modern DBR version."""
        capabilities = DBRCapabilities(dbr_version=(17, 3))

        # Should have all features up to 16.2
        assert capabilities.has_capability(DBRCapability.COMMENT_ON_COLUMN)
        assert capabilities.has_capability(DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON)
        assert capabilities.has_capability(DBRCapability.ICEBERG)
        assert capabilities.has_capability(DBRCapability.INSERT_BY_NAME)
        assert capabilities.has_capability(DBRCapability.JSON_COLUMN_METADATA)
        assert capabilities.has_capability(DBRCapability.REPLACE_ON)
        assert capabilities.has_capability(DBRCapability.STREAMING_TABLE_JSON_METADATA)
        assert capabilities.has_capability(DBRCapability.TIMESTAMPDIFF)

    def test_sql_warehouse(self):
        """Test that SQL warehouses are assumed to have latest features."""
        capabilities = DBRCapabilities(is_sql_warehouse=True)

        # SQL warehouses should have all supported features
        assert capabilities.has_capability(DBRCapability.COMMENT_ON_COLUMN)
        assert capabilities.has_capability(DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON)
        assert capabilities.has_capability(DBRCapability.ICEBERG)
        assert capabilities.has_capability(DBRCapability.INSERT_BY_NAME)
        assert capabilities.has_capability(DBRCapability.JSON_COLUMN_METADATA)
        assert capabilities.has_capability(DBRCapability.REPLACE_ON)
        assert capabilities.has_capability(DBRCapability.TIMESTAMPDIFF)

    def test_sql_warehouse_unsupported_features(self):
        """Test that some features are not supported on SQL warehouses."""
        capabilities = DBRCapabilities(is_sql_warehouse=True)

        # Streaming table features not supported on SQL warehouses yet
        assert not capabilities.has_capability(DBRCapability.STREAMING_TABLE_JSON_METADATA)

    def test_get_required_version(self):
        """Test getting required version strings."""
        assert DBRCapabilities.get_required_version(DBRCapability.COMMENT_ON_COLUMN) == "DBR 16.1+"
        assert (
            DBRCapabilities.get_required_version(DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON)
            == "DBR 17.3+"
        )
        assert DBRCapabilities.get_required_version(DBRCapability.ICEBERG) == "DBR 14.3+"
        assert DBRCapabilities.get_required_version(DBRCapability.INSERT_BY_NAME) == "DBR 12.2+"
        assert (
            DBRCapabilities.get_required_version(DBRCapability.JSON_COLUMN_METADATA) == "DBR 16.2+"
        )
        assert DBRCapabilities.get_required_version(DBRCapability.REPLACE_ON) == "DBR 17.1+"
        assert (
            DBRCapabilities.get_required_version(DBRCapability.STREAMING_TABLE_JSON_METADATA)
            == "DBR 17.1+"
        )
        assert DBRCapabilities.get_required_version(DBRCapability.TIMESTAMPDIFF) == "DBR 10.4+"

    def test_no_connection(self):
        """Test behavior when not connected (no version info)."""
        capabilities = DBRCapabilities(dbr_version=None)

        # Without connection info, assume no capabilities
        assert not capabilities.has_capability(DBRCapability.COMMENT_ON_COLUMN)
        assert not capabilities.has_capability(DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON)
        assert not capabilities.has_capability(DBRCapability.ICEBERG)
        assert not capabilities.has_capability(DBRCapability.INSERT_BY_NAME)
        assert not capabilities.has_capability(DBRCapability.JSON_COLUMN_METADATA)
        assert not capabilities.has_capability(DBRCapability.REPLACE_ON)
        assert not capabilities.has_capability(DBRCapability.STREAMING_TABLE_JSON_METADATA)
        assert not capabilities.has_capability(DBRCapability.TIMESTAMPDIFF)

    def test_enabled_capabilities_property(self):
        """Test the enabled_capabilities method."""
        capabilities = DBRCapabilities(dbr_version=(16, 2))

        enabled = capabilities.enabled_capabilities()

        # Should include all capabilities supported by DBR 16.2
        expected = {
            DBRCapability.COMMENT_ON_COLUMN,
            DBRCapability.ICEBERG,
            DBRCapability.INSERT_BY_NAME,
            DBRCapability.JSON_COLUMN_METADATA,
            DBRCapability.TIMESTAMPDIFF,
        }

        assert expected.issubset(enabled)

        # Should not include capabilities requiring newer versions
        assert DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON not in enabled
        assert DBRCapability.REPLACE_ON not in enabled
        assert DBRCapability.STREAMING_TABLE_JSON_METADATA not in enabled


class TestPerComputeInstances:
    """Test that different compute resources have separate capability instances."""

    def test_multiple_compute_resources(self):
        """Test that different compute resources can have different capabilities."""
        # Compute 1: Old DBR cluster
        capabilities_1 = DBRCapabilities(dbr_version=(10, 0), is_sql_warehouse=False)
        assert not capabilities_1.has_capability(DBRCapability.ICEBERG)

        # Compute 2: New SQL warehouse
        capabilities_2 = DBRCapabilities(dbr_version=None, is_sql_warehouse=True)
        assert capabilities_2.has_capability(DBRCapability.ICEBERG)

        # Verify compute 1 still returns same result (separate instances)
        assert not capabilities_1.has_capability(DBRCapability.ICEBERG)

    def test_updating_capabilities_for_new_compute(self):
        """Test that recreating a capabilities object reflects new compute info."""
        # Start with old version
        old_capabilities = DBRCapabilities(dbr_version=(10, 0))
        assert not old_capabilities.has_capability(DBRCapability.ICEBERG)

        # Simulate connecting to new compute by creating new instance
        new_capabilities = DBRCapabilities(dbr_version=(16, 2))
        assert new_capabilities.has_capability(DBRCapability.ICEBERG)


class TestCapabilitySpecs:
    """Test capability specification functionality."""

    def test_all_capabilities_have_specs(self):
        """Test that all capability enums have specifications."""
        for capability in DBRCapability:
            assert capability in DBRCapabilities.CAPABILITY_SPECS
            spec = DBRCapabilities.CAPABILITY_SPECS[capability]
            assert isinstance(spec, CapabilitySpec)
            assert spec.min_version is not None

    def test_version_requirements(self):
        """Test that version requirements are correctly specified."""
        specs = DBRCapabilities.CAPABILITY_SPECS

        # Check known version requirements
        assert specs[DBRCapability.TIMESTAMPDIFF].min_version == (10, 4)
        assert specs[DBRCapability.ICEBERG].min_version == (14, 3)
        assert specs[DBRCapability.COMMENT_ON_COLUMN].min_version == (16, 1)
        assert specs[DBRCapability.JSON_COLUMN_METADATA].min_version == (16, 2)
        assert specs[DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON].min_version == (17, 3)

    def test_describe_json_boundary(self):
        """Test DESCRIBE_TABLE_EXTENDED_AS_JSON is available at 17.3 but not 17.2."""
        unsupported = DBRCapabilities(dbr_version=(17, 2))
        assert not unsupported.has_capability(DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON)

        supported = DBRCapabilities(dbr_version=(17, 3))
        assert supported.has_capability(DBRCapability.DESCRIBE_TABLE_EXTENDED_AS_JSON)

    @pytest.mark.parametrize(
        "capability,floor",
        [
            (DBRCapability.INSERT_BY_NAME_REPLACE_WHERE, (18, 0)),
            (DBRCapability.INSERT_BY_NAME_REPLACE_ON, (18, 1)),
        ],
    )
    def test_insert_by_name_replace_boundary(self, capability, floor):
        """BY NAME with REPLACE WHERE / REPLACE ON needs its DBR floor or a SQL warehouse."""
        cluster_164 = DBRCapabilities(dbr_version=(16, 4), is_sql_warehouse=False)
        assert cluster_164.has_capability(DBRCapability.INSERT_BY_NAME)
        assert not cluster_164.has_capability(capability)

        below_floor = DBRCapabilities(dbr_version=(floor[0], floor[1] - 1), is_sql_warehouse=False)
        assert not below_floor.has_capability(capability)

        at_floor = DBRCapabilities(dbr_version=floor, is_sql_warehouse=False)
        assert at_floor.has_capability(capability)

        warehouse = DBRCapabilities(is_sql_warehouse=True)
        assert warehouse.has_capability(capability)

    def test_sql_warehouse_support_flags(self):
        """Test that SQL warehouse support is correctly specified."""
        specs = DBRCapabilities.CAPABILITY_SPECS

        # Most features are supported on SQL warehouses
        assert specs[DBRCapability.TIMESTAMPDIFF].sql_warehouse_supported
        assert specs[DBRCapability.ICEBERG].sql_warehouse_supported

        # But some are not yet available
        assert not specs[DBRCapability.STREAMING_TABLE_JSON_METADATA].sql_warehouse_supported
