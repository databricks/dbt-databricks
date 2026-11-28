import pytest
from dbt.tests import util
from dbt.tests.adapter.constraints import fixtures
from dbt.tests.adapter.constraints.test_constraints import (
    BaseConstraintsRollback,
    BaseIncrementalConstraintsColumnsEqual,
    BaseIncrementalConstraintsRollback,
    BaseTableConstraintsColumnsEqual,
    BaseViewConstraintsColumnsEqual,
)

from tests.functional.adapter.constraints import fixtures as override_fixtures
from tests.functional.adapter.fixtures import MaterializationV2Mixin, RerunSafeMixin


class DatabricksConstraintsBase:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": False}}

    @pytest.fixture(scope="class")
    def schema_string_type(self, string_type):
        return string_type

    @pytest.fixture(scope="class")
    def string_type(self):
        return "string"

    @pytest.fixture(scope="class")
    def int_type(self):
        return "int"

    @pytest.fixture(scope="class")
    def schema_int_type(self, int_type):
        return int_type

    @pytest.fixture(scope="class")
    def data_types(self, schema_int_type, int_type, string_type):
        # sql_column_value, schema_data_type, error_data_type
        return [
            ["1", int_type, int_type],
            ['"1"', string_type, string_type],
            ["true", "boolean", "boolean"],
            ['array("1","2","3")', "array<string>", "array"],
            ["array(1,2,3)", "array<int>", "array"],
            ["cast('2019-01-01' as date)", "date", "date"],
            ["cast('2019-01-01' as timestamp)", "timestamp", "timestamp"],
            ["cast(1.0 AS DECIMAL(4, 2))", "decimal", "decimal"],
        ]


@pytest.mark.skip_profile("databricks_cluster")
class TestTableConstraintsColumnsEqual(DatabricksConstraintsBase, BaseTableConstraintsColumnsEqual):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "my_model_wrong_order.sql": fixtures.my_model_wrong_order_sql,
            "my_model_wrong_name.sql": fixtures.my_model_wrong_name_sql,
            "constraints_schema.yml": override_fixtures.constraints_yml,
        }


@pytest.mark.skip_profile("databricks_cluster")
class TestViewConstraintsColumnsEqual(DatabricksConstraintsBase, BaseViewConstraintsColumnsEqual):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "my_model_wrong_order.sql": fixtures.my_model_view_wrong_order_sql,
            "my_model_wrong_name.sql": fixtures.my_model_view_wrong_name_sql,
            "constraints_schema.yml": override_fixtures.constraints_yml,
        }


@pytest.mark.skip_profile("databricks_cluster")
class TestIncrementalConstraintsColumnsEqual(
    DatabricksConstraintsBase, BaseIncrementalConstraintsColumnsEqual
):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "my_model_wrong_order.sql": fixtures.my_model_incremental_wrong_order_sql,
            "my_model_wrong_name.sql": fixtures.my_model_incremental_wrong_name_sql,
            "constraints_schema.yml": override_fixtures.constraints_yml,
        }


class BaseConstraintsRollbackSetup:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": False}}

    @pytest.fixture(scope="class")
    def expected_error_messages(self):
        return [
            "violate the new CHECK constraint",
            "DELTA_NEW_CHECK_CONSTRAINT_VIOLATION",
            "violate the new NOT NULL constraint",
            "(id > 0) violated by row with values:",  # incremental mats
            "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES",  # incremental mats
        ]

    def assert_expected_error_messages(self, error_message, expected_error_messages):
        # This needs to be ANY instead of ALL
        # The CHECK constraint is added before the NOT NULL constraint
        # and different connection types display/truncate the error message in different ways...
        assert any(msg in error_message for msg in expected_error_messages)


@pytest.mark.skip_profile("databricks_cluster")
class TestTableConstraintsRollback(BaseConstraintsRollbackSetup, BaseConstraintsRollback):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "my_model.sql": fixtures.my_model_sql,
            "constraints_schema.yml": override_fixtures.constraints_yml,
        }

    # On Spark/Databricks, constraints are applied *after* the table is replaced.
    # We don't have any way to "rollback" the table to its previous happy state.
    # So the 'color' column will be updated to 'red', instead of 'blue'.
    @pytest.fixture(scope="class")
    def expected_color(self):
        return "red"


@pytest.mark.skip_profile("databricks_cluster")
class TestIncrementalConstraintsRollback(
    BaseConstraintsRollbackSetup, BaseIncrementalConstraintsRollback
):
    # color stays blue for incremental models since it's a new row that just
    # doesn't get inserted
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "my_model.sql": fixtures.my_incremental_model_sql,
            "constraints_schema.yml": override_fixtures.constraints_yml,
        }


@pytest.mark.skip_profile("databricks_cluster")
class TestIncrementalForeignKeyExpressionConstraint:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": False}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.incremental_foreign_key_schema_yml,
            "raw_numbers.sql": fixtures.incremental_foreign_key_model_raw_numbers_sql,
            "stg_numbers.sql": fixtures.incremental_foreign_key_model_stg_numbers_sql,
        }

    def test_incremental_foreign_key_constraint(self, project):
        unformatted_constraint_schema_yml = util.read_file("models", "schema.yml")
        util.write_file(
            unformatted_constraint_schema_yml.format(schema=project.test_schema),
            "models",
            "schema.yml",
        )

        util.run_dbt(["run", "--select", "raw_numbers"])
        util.run_dbt(["run", "--select", "stg_numbers"])
        util.run_dbt(["run", "--select", "stg_numbers"])

        # Verify the expression-form foreign key is registered in information_schema.
        referential_constraints = project.run_sql(
            """
            SELECT constraint_name
            FROM {database}.information_schema.referential_constraints
            WHERE constraint_schema = '{schema}'
            """,
            fetch="all",
        )
        assert any(row[0] == "fk_n" for row in referential_constraints), (
            f"expected FK 'fk_n' from the expression-form constraint, got {referential_constraints}"
        )


@pytest.mark.skip_profile("databricks_cluster")
class TestCustomConstraint:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": False}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "custom_constraint_model.sql": override_fixtures.custom_constraint_model_sql,
            "schema.yml": override_fixtures.custom_constraint_schema_yml,
        }

    def test_custom_constraint_applied(self, project):
        util.run_dbt(["run"])
        rows = project.run_sql(
            "show tblproperties {database}.{schema}.custom_constraint_model", fetch="all"
        )
        constraints = {
            row.key: row.value for row in rows if row.key.startswith("delta.constraints.")
        }
        assert constraints.get("delta.constraints.custom_id_positive") == "id > 0", (
            f"custom constraint not persisted as expected; delta.constraints = {constraints}"
        )


@pytest.mark.skip_profile("databricks_cluster")
class TestForeignKeyParentConstraint:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": False}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.parent_foreign_key,
            "parent_table.sql": override_fixtures.parent_sql,
            "child_table.sql": override_fixtures.child_sql,
        }

    def test_foreign_key_constraint(self, project):
        util.run_dbt(["build"])


@pytest.mark.skip_profile("databricks_cluster")
class TestIncrementalPrimaryKeyConstraintReconciliation:
    """A primary key's non-round-trippable fields must not trigger reconciliation on an incremental
    run. RELY (#1513) is not readable from information_schema, and an unnamed PK (#1333) is given a
    server-assigned name the model lacks; treating either as a change drops the PK with CASCADE
    every run, silently dropping the child's foreign key. The parent PK here is both unnamed and
    RELY, so this guards both fixes.
    The same holds for a custom constraint that declares the primary key.
    """

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": False}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.incremental_rely_pk_cascade_schema_yml,
            "rely_parent.sql": override_fixtures.incremental_rely_pk_parent_sql,
            "rely_child.sql": override_fixtures.incremental_rely_pk_child_sql,
            "custom_schema.yml": override_fixtures.incremental_custom_rely_pk_cascade_schema_yml,
            "custom_rely_parent.sql": override_fixtures.incremental_custom_rely_pk_parent_sql,
            "custom_rely_child.sql": override_fixtures.incremental_custom_rely_pk_child_sql,
        }

    def _foreign_key_names(self, project):
        rows = project.run_sql(
            """
            SELECT constraint_name
            FROM {database}.information_schema.referential_constraints
            WHERE constraint_schema = '{schema}'
            """,
            fetch="all",
        )
        return {row[0] for row in rows}

    def test_unnamed_rely_pk_reconcile_keeps_dependent_foreign_key(self, project):
        util.run_dbt(["build"])
        assert {"fk_rely_child", "fk_custom_rely_child"} <= self._foreign_key_names(project)

        util.run_dbt(["run", "--select", "rely_parent", "custom_rely_parent"])

        assert {"fk_rely_child", "fk_custom_rely_child"} <= self._foreign_key_names(project)


@pytest.mark.skip_profile("databricks_cluster")
class TestV2IncrementalPrimaryKeyConstraintReconciliation(
    MaterializationV2Mixin, TestIncrementalPrimaryKeyConstraintReconciliation
):
    pass


@pytest.mark.skip_profile("databricks_cluster")
class TestIncrementalMultipleUnnamedForeignKeys:
    """Two unnamed foreign keys to the same parent must both survive an incremental run. Without a
    deterministic name, the model's name=None never matches the catalog's server-assigned name, so
    the diff drops and re-adds both every run, and the unnamed re-adds collide on the server-derived
    name with DELTA_CONSTRAINT_ALREADY_EXISTS (#1344).
    """

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": False}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.incremental_multiple_fk_schema_yml,
            "multi_fk_parent.sql": override_fixtures.incremental_multiple_fk_parent_sql,
            "multi_fk_child.sql": override_fixtures.incremental_multiple_fk_child_sql,
        }

    def _foreign_keys(self, project):
        rows = project.run_sql(
            """
            SELECT kcu.column_name, tc.constraint_name
            FROM {database}.information_schema.key_column_usage kcu
            JOIN {database}.information_schema.table_constraints tc
              ON kcu.constraint_name = tc.constraint_name
             AND kcu.constraint_schema = tc.constraint_schema
            WHERE tc.constraint_schema = '{schema}'
              AND tc.table_name = 'multi_fk_child'
              AND tc.constraint_type = 'FOREIGN KEY'
            """,
            fetch="all",
        )
        return {(row[0], row[1]) for row in rows}

    def test_multiple_unnamed_fks_survive_incremental_run(self, project):
        util.run_dbt(["build"])
        created = self._foreign_keys(project)
        assert {column for column, _ in created} == {"parent_a", "parent_b"}

        # The incremental re-run must not drop and re-add the unnamed FKs (they would collide).
        util.run_dbt(["run", "--select", "multi_fk_child"])

        assert self._foreign_keys(project) == created


class TestV2IncrementalMultipleUnnamedForeignKeys(TestIncrementalMultipleUnnamedForeignKeys):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": True}}


@pytest.mark.skip_profile("databricks_cluster")
class TestIncrementalContractOffPreservesConstraints(RerunSafeMixin):
    """Constraints are reconciled only when the contract is enforced; when unenforced, a no-op."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": True}}

    @pytest.fixture(scope="class")
    def relations_to_reset(self):
        return ("contract_off_pk",)

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.incremental_contract_off_pk_enforced_schema_yml,
            "contract_off_pk.sql": override_fixtures.incremental_contract_off_pk_sql,
        }

    def _primary_key_names(self, project):
        rows = project.run_sql(
            """
            SELECT constraint_name
            FROM {database}.information_schema.table_constraints
            WHERE table_schema = '{schema}' AND constraint_type = 'PRIMARY KEY'
            """,
            fetch="all",
        )
        return {row[0] for row in rows}

    def test_contract_off_incremental_preserves_existing_pk(self, project):
        # Run 1 (contract enforced): the primary key is created server-side.
        util.run_dbt(["run"])
        assert "pk_contract_off" in self._primary_key_names(project)

        # Flip contract.enforced to false, then run the incremental merge again.
        util.write_file(
            override_fixtures.incremental_contract_off_pk_unenforced_schema_yml,
            "models",
            "schema.yml",
        )
        util.run_dbt(["run"])

        # The existing PK must be left untouched, not silently dropped.
        assert "pk_contract_off" in self._primary_key_names(project)


@pytest.mark.skip_profile("databricks_cluster")
class TestV2IncrementalUnnamedPrimaryKeyReconciliation:
    """V2: unnamed parent PK re-run must leave the dependent FK intact."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": True}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.incremental_v2_unnamed_pk_cascade_schema_yml,
            "v2_unnamed_pk_parent.sql": override_fixtures.incremental_v2_unnamed_pk_parent_sql,
            "v2_unnamed_pk_child.sql": override_fixtures.incremental_v2_unnamed_pk_child_sql,
        }

    def _foreign_key_names(self, project):
        rows = project.run_sql(
            """
            SELECT constraint_name
            FROM {database}.information_schema.referential_constraints
            WHERE constraint_schema = '{schema}'
            """,
            fetch="all",
        )
        return {row[0] for row in rows}

    def test_unnamed_pk_reconcile_keeps_dependent_foreign_key(self, project):
        util.run_dbt(["build"])
        assert "fk_v2_unnamed_pk_child" in self._foreign_key_names(project)

        util.run_dbt(["run", "--select", "v2_unnamed_pk_parent"])

        assert "fk_v2_unnamed_pk_child" in self._foreign_key_names(project)


@pytest.mark.skip_profile("databricks_cluster")
class TestV2KeyConstraintsQuoteColumns:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": True}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.quoted_key_columns_schema_yml,
            "quoted_key_columns_parent.sql": override_fixtures.quoted_key_columns_parent_sql,
            "quoted_key_columns_child.sql": override_fixtures.quoted_key_columns_child_sql,
        }

    def test_key_constraints_on_columns_needing_quotes(self, project):
        util.run_dbt(["run"])

        rows = project.run_sql(
            """
            SELECT kcu.constraint_name, kcu.column_name
            FROM {database}.information_schema.key_column_usage kcu
            WHERE kcu.table_schema = '{schema}'
            """,
            fetch="all",
        )
        assert {(row[0], row[1]) for row in rows} == {
            ("pk_quoted_key_columns_parent", "Id"),
            ("pk_quoted_key_columns_child", "Item Id"),
            ("fk_quoted_key_columns_child", "Parent Id"),
        }


class V2SaferReplaceKeysBase:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": True}}

    def _key_constraints(self, project):
        rows = project.run_sql(
            """
            SELECT table_name, constraint_type, constraint_name
            FROM {database}.information_schema.table_constraints
            WHERE constraint_schema = '{schema}'
              AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY')
            """,
            fetch="all",
        )
        return {tuple(row) for row in rows}


@pytest.mark.skip_profile("databricks_cluster")
class TestV2SaferReplaceUnnamedKeyNames(V2SaferReplaceKeysBase):
    """V2: unnamed PK/FK names must survive safer replace, incremental and table re-runs."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.safer_replace_unnamed_keys_schema_yml,
            "safer_keys_parent.sql": override_fixtures.safer_replace_unnamed_keys_parent_sql,
            "safer_keys_child.sql": override_fixtures.safer_replace_unnamed_keys_child_sql,
        }

    def test_unnamed_key_names_are_stable(self, project):
        util.run_dbt(["build"])
        created = self._key_constraints(project)
        assert {(table, kind) for table, kind, _ in created} == {
            ("safer_keys_parent", "PRIMARY KEY"),
            ("safer_keys_child", "PRIMARY KEY"),
            ("safer_keys_child", "FOREIGN KEY"),
        }

        util.run_dbt(["run", "--full-refresh", "--select", "safer_keys_child"])
        assert self._key_constraints(project) == created

        util.run_dbt(["run", "--select", "safer_keys_child"])
        assert self._key_constraints(project) == created

        util.run_dbt(["run", "--select", "safer_keys_parent"])
        assert self._key_constraints(project) == created


@pytest.mark.skip_profile("databricks_cluster")
class TestV2SaferReplaceTableKeyReruns(V2SaferReplaceKeysBase):
    """V2: re-running a safer-replace table must not collide with its own PK name (#1091)."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.safer_replace_table_keys_schema_yml,
            "safer_table_unnamed_pk.sql": override_fixtures.safer_replace_table_keys_sql,
            "safer_table_named_pk.sql": override_fixtures.safer_replace_table_keys_sql,
        }

    def test_key_names_survive_reruns(self, project):
        util.run_dbt(["run"])
        created = self._key_constraints(project)
        assert {(table, kind) for table, kind, _ in created} == {
            ("safer_table_unnamed_pk", "PRIMARY KEY"),
            ("safer_table_named_pk", "PRIMARY KEY"),
        }
        assert ("safer_table_named_pk", "PRIMARY KEY", "safer_table_named_pk_pk") in created

        for _ in range(2):
            util.run_dbt(["run"])
            assert self._key_constraints(project) == created


@pytest.mark.skip_profile("databricks_cluster")
class TestV2SaferReplaceInvalidKeyPreservesTarget(RerunSafeMixin):
    """V2: a key the server rejects must fail safer replace before the existing table is swapped."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": True}}

    @pytest.fixture(scope="class")
    def relations_to_reset(self):
        return ("safer_failure_child", "safer_failure_parent")

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.safer_replace_failure_schema_yml,
            "safer_failure_parent.sql": override_fixtures.safer_replace_failure_parent_sql,
            "safer_failure_child.sql": override_fixtures.safer_replace_failure_child_sql,
        }

    def _child_ids(self, project):
        rows = project.run_sql(
            "select id from {database}.{schema}.safer_failure_child", fetch="all"
        )
        return [row[0] for row in rows]

    def test_invalid_foreign_key_keeps_previous_rows(self, project):
        util.run_dbt(["run"])
        assert self._child_ids(project) == [1]

        # The parent has no primary key, so the server rejects the foreign key.
        util.write_file(
            override_fixtures.safer_replace_failure_invalid_fk_schema_yml, "models", "schema.yml"
        )
        util.write_file(
            override_fixtures.safer_replace_failure_child_updated_sql,
            "models",
            "safer_failure_child.sql",
        )
        util.run_dbt(["run", "--select", "safer_failure_child"], expect_pass=False)

        assert self._child_ids(project) == [1]


@pytest.mark.skip_profile("databricks_cluster")
class TestV2SaferReplaceSelfReferencingKey:
    """V2: safer replace of a table whose FK references its own PK succeeds and keeps both keys."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"use_materialization_v2": True}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": override_fixtures.safer_replace_self_reference_schema_yml,
            "sources.yml": override_fixtures.safer_replace_self_reference_sources_yml,
            "safer_self_ref.sql": override_fixtures.safer_replace_self_reference_sql,
        }

    def _key_constraints(self, project):
        rows = project.run_sql(
            """
            SELECT constraint_type, constraint_name
            FROM {database}.information_schema.table_constraints
            WHERE constraint_schema = '{schema}'
              AND table_name = 'safer_self_ref'
              AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY')
            """,
            fetch="all",
        )
        return {tuple(row) for row in rows}

    def test_self_referencing_key_survives_replacements(self, project):
        util.run_dbt(["run"])

        util.write_file(
            override_fixtures.safer_replace_self_reference_fk_schema_yml, "models", "schema.yml"
        )
        util.write_file(
            override_fixtures.safer_replace_self_reference_updated_sql,
            "models",
            "safer_self_ref.sql",
        )
        util.run_dbt(["run"])
        keys = self._key_constraints(project)
        assert {kind for kind, _ in keys} == {"PRIMARY KEY", "FOREIGN KEY"}

        util.run_dbt(["run"])
        assert self._key_constraints(project) == keys
        rows = project.run_sql(
            "select id, parent_id from {database}.{schema}.safer_self_ref", fetch="all"
        )
        assert [tuple(row) for row in rows] == [(2, 2)]
