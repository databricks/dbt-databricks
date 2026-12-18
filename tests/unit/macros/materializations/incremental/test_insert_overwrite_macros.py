from unittest.mock import Mock

import pytest

from dbt.adapters.databricks.column import DatabricksColumn
from tests.unit.macros.base import MacroTestBase


class TestInsertOverwriteMacros(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "strategies.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros/materializations/incremental"]

    @pytest.fixture(scope="class")
    def spark_template_names(self) -> list:
        # Need spark templates for partition_cols macro
        return ["adapters.sql"]

    @pytest.fixture(autouse=True)
    def setup_mock_columns(self, context):
        """Mock the adapter methods needed for the macro"""
        # Mock get_columns_in_relation to return some test columns
        mock_column_a = Mock()
        mock_column_a.name = "a"
        mock_column_a.quoted = "a"
        mock_column_b = Mock()
        mock_column_b.name = "b"
        mock_column_b.quoted = "b"

        context["adapter"].get_columns_in_relation.return_value = [mock_column_a, mock_column_b]

        # Mock is_cluster to return True by default (cluster environment)
        context["adapter"].is_cluster.return_value = True

        # Mock has_capability - by default support both replace_on and insert_by_name
        def has_dbr_capability_side_effect(capability_name):
            if capability_name == "replace_on":
                return True  # Default to DBR 17.1+
            elif capability_name == "insert_by_name":
                return True  # Default to DBR 12.2+
            return False

        context["adapter"].has_dbr_capability = Mock(side_effect=has_dbr_capability_side_effect)
        # Mock behavior flags
        mock_behavior = Mock()
        mock_behavior.use_replace_on_for_insert_overwrite = (
            True  # Default to True for behavior flag
        )
        context["adapter"].behavior = mock_behavior

        # Mock exceptions.warn to return empty string to avoid polluting SQL output
        context["exceptions"].warn.return_value = ""

    @pytest.mark.parametrize(
        "has_replace_on_capability,expected_sql",
        [
            (
                False,  # DBR < 17.1
                """
                insert overwrite table target_table
                partition (a)
                by name
                select * from source_table
                """,
            ),
            (
                True,  # DBR >= 17.1
                """
                insert into table target_table as t
                replace on (t.`a` <=> s.`a`)
                (select `a`, `b` from source_table) as s
                """,
            ),
        ],
    )
    def test_get_dynamic_insert_overwrite_sql__dbr_version_syntax(
        self, template, context, config, has_replace_on_capability, expected_sql
    ):
        """Test that different DBR versions use appropriate dynamic insert overwrite syntax"""

        # Mock has_capability to control REPLACE ON support
        def has_dbr_capability_side_effect(capability_name):
            if capability_name == "replace_on":
                return has_replace_on_capability
            elif capability_name == "insert_by_name":
                return True
            return False

        context["adapter"].has_dbr_capability = Mock(side_effect=has_dbr_capability_side_effect)
        config["partition_by"] = ["a"]

        source_relation = Mock()
        source_relation.__str__ = lambda self: "source_table"
        target_relation = Mock()
        target_relation.__str__ = lambda self: "target_table"

        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
        )

        self.assert_sql_equal(result, expected_sql)

    @pytest.mark.parametrize(
        "config_key,test_description",
        [
            (
                "partition_by",
                "multiple partition columns",
            ),
            (
                "liquid_clustered_by",
                "liquid clustering columns when no partitioning is defined",
            ),
        ],
    )
    def test_get_insert_overwrite_sql__modern_dbr_version_multiple_columns(
        self, template, context, config, config_key, test_description
    ):
        """Test that DBR >= 17.1 uses REPLACE ON syntax with multiple columns"""

        # Mock has_capability to support REPLACE ON
        def has_dbr_capability_side_effect(capability_name):
            if capability_name == "replace_on":
                return True
            elif capability_name == "insert_by_name":
                return True
            return False

        context["adapter"].has_dbr_capability = Mock(side_effect=has_dbr_capability_side_effect)
        config[config_key] = ["a", "b"]

        source_relation = Mock()
        source_relation.__str__ = lambda self: "source_table"
        target_relation = Mock()
        target_relation.__str__ = lambda self: "target_table"

        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
        )

        # Verify it uses REPLACE ON syntax with multiple conditions
        expected_sql = """
            insert into table target_table as t
            replace on (t.`a` <=> s.`a` AND t.`b` <=> s.`b`)
            (select `a`, `b` from source_table) as s
        """

        self.assert_sql_equal(result, expected_sql)

    def test_get_insert_overwrite_sql__non_ascii_columns_replace_on(
        self, template, context, config
    ):
        """Non-ASCII columns must be back-quoted in the REPLACE ON path (issue #1594)."""
        mock_col = Mock()
        mock_col.name = "あ"
        mock_col.quoted = "`あ`"
        context["adapter"].get_columns_in_relation.return_value = [mock_col]
        config["partition_by"] = ["あ"]

        source_relation = Mock()
        source_relation.__str__ = lambda self: "source_table"
        target_relation = Mock()
        target_relation.__str__ = lambda self: "target_table"

        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
        )

        expected_sql = """
            insert into table target_table as t
            replace on (t.`あ` <=> s.`あ`)
            (select `あ` from source_table) as s
        """
        self.assert_sql_equal(result, expected_sql)

    @pytest.mark.parametrize("has_replace_on", [False, True])
    def test_get_insert_overwrite_sql__no_partitions_and_liquid_clustered(
        self, template, context, config, has_replace_on
    ):
        """
        Test that empty partition_by and liquid_clustered_by falls back to INSERT OVERWRITE
        regardless of DBR version
        """

        # Mock has_capability
        def has_dbr_capability_side_effect(capability_name):
            if capability_name == "replace_on":
                return has_replace_on
            elif capability_name == "insert_by_name":
                return True
            return False

        context["adapter"].has_dbr_capability = Mock(side_effect=has_dbr_capability_side_effect)
        # No partition_by set in config

        source_relation = Mock()
        source_relation.__str__ = lambda self: "source_table"
        target_relation = Mock()
        target_relation.__str__ = lambda self: "target_table"

        # Run the macro
        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
        )

        # Verify it uses regular INSERT OVERWRITE syntax
        expected_sql = """
            insert overwrite table target_table by name select * from source_table
        """

        self.assert_sql_equal(result, expected_sql)

    def test_get_insert_overwrite_sql__behavior_flag_disabled_cluster(
        self, template, context, config
    ):
        """Test behavior flag disabled on cluster still uses REPLACE ON (ignored for clusters)"""

        # Mock has_capability to support REPLACE ON
        def has_dbr_capability_side_effect(capability_name):
            if capability_name == "replace_on":
                return True
            elif capability_name == "insert_by_name":
                return True
            return False

        context["adapter"].has_dbr_capability = Mock(side_effect=has_dbr_capability_side_effect)
        # Cluster environment (default from setup)
        context["adapter"].is_cluster.return_value = True
        # Disable the behavior flag
        context["adapter"].behavior.use_replace_on_for_insert_overwrite = False
        config["partition_by"] = ["a"]

        source_relation = Mock()
        source_relation.__str__ = lambda self: "source_table"
        target_relation = Mock()
        target_relation.__str__ = lambda self: "target_table"

        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
        )

        # Verify it uses REPLACE ON syntax because cluster with DBR 17.1+ always uses new syntax
        expected_sql = """
            insert into table target_table as t
            replace on (t.`a` <=> s.`a`)
            (select `a`, `b` from source_table) as s
        """

        self.assert_sql_equal(result, expected_sql)

    @pytest.mark.parametrize(
        "use_replace_on_flag,expect_warning",
        [
            (False, False),  # Flag disabled: user did not opt in, no warning
            (True, True),  # Flag enabled: user expected REPLACE ON, warn about fallback
        ],
    )
    def test_get_insert_overwrite_sql__old_dbr_cluster_behavior_flag(
        self, template, context, config, use_replace_on_flag, expect_warning
    ):
        """Old DBR cluster always uses legacy INSERT OVERWRITE SQL regardless of flag,
        but warns when the user opted into REPLACE ON via the flag."""

        # Mock has_capability to NOT support REPLACE ON (DBR < 17.1)
        def has_dbr_capability_side_effect(capability_name):
            if capability_name == "replace_on":
                return False
            elif capability_name == "insert_by_name":
                return True
            return False

        context["adapter"].has_dbr_capability = Mock(side_effect=has_dbr_capability_side_effect)
        # Cluster environment
        context["adapter"].is_cluster.return_value = True
        # Set the behavior flag (should not affect old DBR clusters)
        context["adapter"].behavior.use_replace_on_for_insert_overwrite = use_replace_on_flag
        context["exceptions"].warn.reset_mock()
        config["partition_by"] = ["a"]

        source_relation = Mock()
        source_relation.__str__ = lambda self: "source_table"
        target_relation = Mock()
        target_relation.__str__ = lambda self: "target_table"

        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
        )

        expected_sql = """
            insert overwrite table target_table
            partition (a)
            by name
            select * from source_table
        """
        self.assert_sql_equal(result, expected_sql)

        if expect_warning:
            context["exceptions"].warn.assert_called_once()
        else:
            context["exceptions"].warn.assert_not_called()

    @pytest.mark.parametrize(
        "use_replace_on_flag,expected_sql",
        [
            (
                False,  # Behavior flag disabled
                """
                insert overwrite table target_table
                partition (a)
                by name
                select * from source_table
                """,
            ),
            (
                True,  # Behavior flag enabled
                """
                insert into table target_table as t
                replace on (t.`a` <=> s.`a`)
                (select `a`, `b` from source_table) as s
                """,
            ),
        ],
    )
    def test_get_insert_overwrite_sql__sql_warehouse_behavior_flag(
        self, template, context, config, use_replace_on_flag, expected_sql
    ):
        """Test that SQL warehouse behavior flag controls INSERT OVERWRITE syntax,
        and that no warning is emitted on either path (regression for #1305)."""

        # Mock has_capability (SQL warehouses are assumed capable)
        def has_dbr_capability_side_effect(capability_name):
            if capability_name == "replace_on":
                return True  # SQL warehouses are assumed capable
            elif capability_name == "insert_by_name":
                return True
            return False

        context["adapter"].has_dbr_capability = Mock(side_effect=has_dbr_capability_side_effect)
        # SQL warehouse (not cluster)
        context["adapter"].is_cluster.return_value = False
        # Set the behavior flag
        context["adapter"].behavior.use_replace_on_for_insert_overwrite = use_replace_on_flag
        context["exceptions"].warn.reset_mock()
        config["partition_by"] = ["a"]

        source_relation = Mock()
        source_relation.__str__ = lambda self: "source_table"
        target_relation = Mock()
        target_relation.__str__ = lambda self: "target_table"

        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
        )

        self.assert_sql_equal(result, expected_sql)
        context["exceptions"].warn.assert_not_called()


class TestInsertOverwriteByNameReplaceOn(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "strategies.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros/materializations/incremental"]

    @pytest.fixture(scope="class")
    def spark_template_names(self) -> list:
        return ["adapters.sql"]

    @pytest.fixture
    def source_relation(self):
        source = Mock()
        source.__str__ = lambda self: "source_table"
        return source

    @pytest.fixture
    def target_relation(self):
        target = Mock()
        target.__str__ = lambda self: "target_table"
        return target

    @pytest.fixture(autouse=True)
    def setup(self, context, config, source_relation, target_relation):
        def column(name):
            col = Mock()
            col.name = name
            return col

        columns = {
            id(source_relation): [column("A"), column("p"), column("source_only")],
            id(target_relation): [column("a"), column("p"), column("target_only")],
        }
        context["adapter"].get_columns_in_relation = Mock(side_effect=lambda r: columns[id(r)])
        context["adapter"].is_cluster.return_value = False
        context["adapter"].behavior.use_replace_on_for_insert_overwrite = True
        context["adapter"].has_dbr_capability = Mock(return_value=True)
        context["incremental_validate_on_schema_change"] = (
            lambda on_schema_change, default: on_schema_change or default
        )
        config["partition_by"] = ["p"]

    def test_ignore__projects_target_columns_by_name(
        self, template, context, source_relation, target_relation
    ):
        result = self.run_macro_raw(
            template, "get_insert_overwrite_sql", source_relation, target_relation
        )

        self.assert_sql_equal(
            result,
            """
            insert into table target_table as t by name
            replace on (t.`p` <=> s.`p`)
            (select `A`, `p`, NULL as `target_only` from source_table) as s
            """,
        )
        assert context["adapter"].get_columns_in_relation.call_count == 2

    def test_ignore__known_target_columns_skip_target_describe(
        self, template, context, source_relation, target_relation
    ):
        result = self.run_macro_raw(
            template,
            "get_insert_overwrite_sql",
            source_relation,
            target_relation,
            ["a", "p", "target_only"],
        )

        self.assert_sql_equal(
            result,
            """
            insert into table target_table as t by name
            replace on (t.`p` <=> s.`p`)
            (select `A`, `p`, NULL as `target_only` from source_table) as s
            """,
        )
        context["adapter"].get_columns_in_relation.assert_called_once_with(source_relation)

    @pytest.mark.parametrize("on_schema_change", ["sync_all_columns", "fail"])
    def test_schema_synced__selects_star_without_describe(
        self, template, context, config, source_relation, target_relation, on_schema_change
    ):
        config["on_schema_change"] = on_schema_change

        result = self.run_macro_raw(
            template, "get_insert_overwrite_sql", source_relation, target_relation
        )

        self.assert_sql_equal(
            result,
            """
            insert into table target_table as t by name
            replace on (t.`p` <=> s.`p`)
            (select * from source_table) as s
            """,
        )
        context["adapter"].get_columns_in_relation.assert_not_called()

    @pytest.mark.parametrize(
        "on_schema_change,dest_columns",
        [("append_new_columns", ["a", "p", "target_only"]), ("ignore", [])],
    )
    def test_unreusable_target_columns__describe_target(
        self,
        template,
        context,
        config,
        source_relation,
        target_relation,
        on_schema_change,
        dest_columns,
    ):
        config["on_schema_change"] = on_schema_change

        result = self.run_macro_raw(
            template, "get_insert_overwrite_sql", source_relation, target_relation, dest_columns
        )

        self.assert_sql_equal(
            result,
            """
            insert into table target_table as t by name
            replace on (t.`p` <=> s.`p`)
            (select `A`, `p`, NULL as `target_only` from source_table) as s
            """,
        )
        assert context["adapter"].get_columns_in_relation.call_count == 2

    @staticmethod
    def _macro_from(package_name):
        macro = Mock()
        macro.macro.package_name = package_name
        return macro

    def test_incremental_sql__private_names_skip_target_describe(
        self, template, context, source_relation, target_relation
    ):
        context["get_insert_overwrite_merge_sql"] = self._macro_from("dbt")
        context["adapter"].dispatch = Mock(return_value=self._macro_from("dbt_databricks"))
        arg_dict = {
            "target_relation": target_relation,
            "temp_relation": source_relation,
            "dest_columns": None,
            "incremental_predicates": None,
            "databricks_target_column_names": ["a", "p", "target_only"],
        }

        result = self.run_macro_raw(
            template, "databricks__get_incremental_insert_overwrite_sql", arg_dict
        )

        self.assert_sql_equal(
            result,
            """
            insert into table target_table as t by name
            replace on (t.`p` <=> s.`p`)
            (select `A`, `p`, NULL as `target_only` from source_table) as s
            """,
        )
        context["adapter"].get_columns_in_relation.assert_called_once_with(source_relation)

    def test_incremental_sql__project_merge_override_keeps_dispatch(
        self, template, context, source_relation, target_relation
    ):
        override = self._macro_from("my_project")
        override.return_value = "project override"
        context["get_insert_overwrite_merge_sql"] = self._macro_from("dbt")
        context["adapter"].dispatch = Mock(return_value=override)
        context["get_insert_overwrite_merge_sql"].return_value = "dispatched merge"
        arg_dict = {
            "target_relation": target_relation,
            "temp_relation": source_relation,
            "dest_columns": None,
            "incremental_predicates": None,
            "databricks_target_column_names": ["a", "p", "target_only"],
        }

        result = self.run_macro_raw(
            template, "databricks__get_incremental_insert_overwrite_sql", arg_dict
        )

        self.assert_sql_equal(result, "dispatched merge")
        context["get_insert_overwrite_merge_sql"].assert_called_once_with(
            target_relation, source_relation, None, None
        )

    def test_merge_sql__ignores_standard_dest_columns(
        self, template, context, source_relation, target_relation
    ):
        dest_columns = [DatabricksColumn(column=name, dtype="string") for name in ("a", "p")]

        result = self.run_macro_raw(
            template,
            "databricks__get_insert_overwrite_merge_sql",
            target_relation,
            source_relation,
            dest_columns,
            None,
            None,
        )

        self.assert_sql_equal(
            result,
            """
            insert into table target_table as t by name
            replace on (t.`p` <=> s.`p`)
            (select `A`, `p`, NULL as `target_only` from source_table) as s
            """,
        )
        assert context["adapter"].get_columns_in_relation.call_count == 2

    def test_without_capability__keeps_positional_projection(
        self, template, context, source_relation, target_relation
    ):
        context["adapter"].has_dbr_capability = Mock(
            side_effect=lambda name: name != "insert_by_name_replace_on"
        )

        result = self.run_macro_raw(
            template, "get_insert_overwrite_sql", source_relation, target_relation
        )

        self.assert_sql_equal(
            result,
            """
            insert into table target_table as t
            replace on (t.`p` <=> s.`p`)
            (select `A`, `p`, NULL as `target_only` from source_table) as s
            """,
        )
