import hashlib
from unittest.mock import patch

import pytest
from dbt_common.contracts.constraints import (
    ColumnLevelConstraint,
    ConstraintType,
)
from dbt_common.exceptions import DbtValidationError

from dbt.adapters.databricks.column import DatabricksColumn
from dbt.adapters.databricks.constraints import (
    CheckConstraint,
    CustomConstraint,
    ForeignKeyConstraint,
    PrimaryKeyConstraint,
    TypedConstraint,
    _local_md5,
    is_enforced,
    is_supported,
    parse_column_constraints,
    parse_constraint,
    parse_constraints,
    parse_model_constraints,
    process_constraint,
    synthesize_constraint_name,
    validate_constraint,
)
from dbt.adapters.databricks.impl import DatabricksAdapter


class FakeConstraint(TypedConstraint):
    str_type = "unique"

    def _render_suffix(self):
        return "test"


class TestTypedConstraint:
    def test_typed_constraint_from_dict__invalid_type(self):
        with pytest.raises(AssertionError, match="Mismatched constraint type"):
            FakeConstraint.from_dict({"type": "custom"})

    def test_render__with_name(self):
        constraint = FakeConstraint(type=ConstraintType.check, name="my_constraint")
        assert constraint.render() == "CONSTRAINT my_constraint test"


class TestCustomConstraint:
    def test_custom_constraint_from_dict__valid(self):
        raw = {"type": "custom", "expression": "1 = 1"}
        assert CustomConstraint(
            type=ConstraintType.custom, expression="1 = 1"
        ) == CustomConstraint.from_dict(raw)

    def test_custom_constraint_from_dict__invalid(self):
        raw = {"type": "custom"}
        with pytest.raises(
            DbtValidationError, match="custom constraint '' is missing required field"
        ):
            CustomConstraint.from_dict(raw)

    def test_custom_constraint_render(self):
        constraint = CustomConstraint(type=ConstraintType.custom, expression="1 = 1")
        assert constraint.render() == "1 = 1"


class TestCheckConstraint:
    def test_check_constraint_from_dict__valid(self):
        raw = {"name": "chk_raw", "type": "check", "expression": "1 = 1"}
        assert CheckConstraint(
            name="chk_raw", type=ConstraintType.check, expression="1 = 1"
        ) == CheckConstraint.from_dict(raw)

    def test_check_constraint_validate__invalid(self):
        raw = {"type": "check"}
        with pytest.raises(
            DbtValidationError, match="check constraint '' is missing required field"
        ):
            CheckConstraint.from_dict(raw)

    def test_custom_constraint_render(self):
        constraint = CheckConstraint.from_dict({"type": "check", "expression": "1 = 1"})
        assert constraint.render().endswith(" CHECK (1 = 1)")


class TestPrimaryKeyConstraint:
    def test_primary_key_constraint_from_dict__valid(self):
        raw = {"type": "primary_key", "columns": ["id"]}
        assert PrimaryKeyConstraint(
            type=ConstraintType.primary_key, columns=["id"]
        ) == PrimaryKeyConstraint.from_dict(raw)

    def test_primary_key_constraint_validate__invalid(self):
        raw = {"type": "primary_key"}
        with pytest.raises(
            DbtValidationError, match="primary_key constraint '' is missing required field"
        ):
            PrimaryKeyConstraint.from_dict(raw)

    def test_primary_key_constraint_render__no_expression(self):
        constraint = PrimaryKeyConstraint(type=ConstraintType.primary_key, columns=["id"])
        assert constraint.render() == "PRIMARY KEY (`id`)"

    def test_primary_key_constraint_render__with_expression(self):
        constraint = PrimaryKeyConstraint(
            type=ConstraintType.primary_key, columns=["id", "other"], expression="DEFERRABLE"
        )
        assert constraint.render() == "PRIMARY KEY (`id`, `other`) DEFERRABLE"

    def test_primary_key_constraint_render__quotes_columns(self):
        constraint = PrimaryKeyConstraint(
            type=ConstraintType.primary_key, name="pk_child", columns=["Item Id", "`Ts`"]
        )
        assert constraint.render() == "CONSTRAINT pk_child PRIMARY KEY (`Item Id`, `Ts`)"

    @pytest.mark.parametrize(
        "column, rendered",
        [
            ("ts TIMESERIES", "`ts` TIMESERIES"),
            ("ts  timeseries ", "`ts` TIMESERIES"),
            ("`ts` TIMESERIES", "`ts` TIMESERIES"),
            ("Event Time TIMESERIES", "`Event Time` TIMESERIES"),
            ("`ts timeseries`", "`ts timeseries`"),
            ("timeseries", "`timeseries`"),
        ],
    )
    def test_primary_key_constraint_render__timeseries_column(self, column, rendered):
        constraint = PrimaryKeyConstraint(type=ConstraintType.primary_key, columns=["id", column])
        assert constraint.render() == f"PRIMARY KEY (`id`, {rendered})"


class TestForeignKeyConstraint:
    def test_foreign_key_constraint_from_dict__valid(self):
        raw = {"type": "foreign_key", "columns": ["id"], "expression": "1 = 1"}
        assert ForeignKeyConstraint(
            type=ConstraintType.foreign_key, columns=["id"], expression="1 = 1"
        ) == ForeignKeyConstraint.from_dict(raw)

    def test_foreign_key_constraint_validate__invalid(self):
        raw = {"type": "foreign_key"}
        with pytest.raises(
            DbtValidationError, match="foreign_key constraint '' is missing required field"
        ):
            ForeignKeyConstraint.from_dict(raw)

    def test_foreign_key_constraint_render__to(self):
        constraint = ForeignKeyConstraint(
            type=ConstraintType.foreign_key,
            columns=["id"],
            to="other_table",
            to_columns=["other_id"],
        )
        assert constraint.render() == "FOREIGN KEY (`id`) REFERENCES other_table (`other_id`)"

    def test_foreign_key_constraint_render__with_expression(self):
        constraint = ForeignKeyConstraint(
            type=ConstraintType.foreign_key,
            columns=["id", "other"],
            expression="REFERENCES other_table (other_id) DEFERRABLE",
        )
        assert (
            constraint.render()
            == "FOREIGN KEY (`id`, `other`) REFERENCES other_table (other_id) DEFERRABLE"
        )

    def test_foreign_key_constraint_render__quotes_columns(self):
        constraint = ForeignKeyConstraint(
            type=ConstraintType.foreign_key,
            name="fk_child_parent",
            columns=["Parent Id"],
            to="`cat`.`sch`.`parent`",
            to_columns=["Id", "`Other Id`"],
        )
        assert constraint.render() == (
            "CONSTRAINT fk_child_parent FOREIGN KEY (`Parent Id`) "
            "REFERENCES `cat`.`sch`.`parent` (`Id`, `Other Id`)"
        )


class TestSynthesizeConstraintName:
    """The model side must reproduce the deterministic name the create-time macro
    (relations/constraints.sql) assigns to an unnamed PK/FK, so the catalog read matches and the
    incremental diff is a no-op instead of churning + colliding (#1333, #1344)."""

    def test_local_md5_reproduces_real_dbt_local_md5(self):
        # `f945e062...` is a name a live create-macro run emitted via dbt's `local_md5` for this
        # exact input, so this pins our `_local_md5` wrapper to dbt's, independent of the scheme.
        assert (
            _local_md5(
                "foreign_key;multi_fk_child;['parent_b'];"
                "`main`.`test17823128660395867514_test_constraints`.`multi_fk_parent`;"
            )
            == "f945e062b14a8f9a207b7900720295f0"
        )

    def test_foreign_key_column_form_input_format(self):
        # Column-form FK identity folds in `to_columns`, so two FKs on the same column to the same
        # parent but different parent columns get distinct names instead of colliding (#1344).
        fk = ForeignKeyConstraint(
            type=ConstraintType.foreign_key,
            name=None,
            columns=["a", "b"],
            to="`c`.`s`.`p`",
            to_columns=["x", "y"],
        )
        expected = hashlib.md5(b"foreign_key;child;['a', 'b'];`c`.`s`.`p`;['x', 'y'];").hexdigest()
        assert synthesize_constraint_name(fk, "child") == expected

    def test_foreign_key_distinct_to_columns_get_distinct_names(self):
        same = dict(type=ConstraintType.foreign_key, name=None, columns=["a"], to="`c`.`s`.`p`")
        fk_x = ForeignKeyConstraint(to_columns=["x"], **same)
        fk_y = ForeignKeyConstraint(to_columns=["y"], **same)
        assert synthesize_constraint_name(fk_x, "child") != synthesize_constraint_name(
            fk_y, "child"
        )

    def test_foreign_key_expression_form(self):
        fk = ForeignKeyConstraint(
            type=ConstraintType.foreign_key,
            name=None,
            columns=["n"],
            expression="(n) REFERENCES `c`.`s`.`p`",
        )
        expected = hashlib.md5(b"foreign_key;child;['n'];(n) REFERENCES `c`.`s`.`p`;").hexdigest()
        assert synthesize_constraint_name(fk, "child") == expected

    def test_foreign_key_expression_form_distinct_columns_get_distinct_names(self):
        same = dict(type=ConstraintType.foreign_key, name=None, expression="REFERENCES p (id)")
        fk_a = ForeignKeyConstraint(columns=["a"], **same)
        fk_b = ForeignKeyConstraint(columns=["b"], **same)
        assert synthesize_constraint_name(fk_a, "child") != synthesize_constraint_name(
            fk_b, "child"
        )

    def test_primary_key_no_expression(self):
        pk = PrimaryKeyConstraint(type=ConstraintType.primary_key, name=None, columns=["n"])
        expected = hashlib.md5(b"primary_key;child;['n'];").hexdigest()
        assert synthesize_constraint_name(pk, "child") == expected

    def test_primary_key_with_expression_includes_rely(self):
        # The macro folds the expression into the PK hash, so a no-change RELY re-run matches
        # (no churn) while a RELY edit changes the name and is reconciled.
        pk_rely = PrimaryKeyConstraint(
            type=ConstraintType.primary_key, name=None, columns=["n"], expression="RELY"
        )
        expected = hashlib.md5(b"primary_key;child;['n'];RELY;").hexdigest()
        assert synthesize_constraint_name(pk_rely, "child") == expected
        pk_plain = PrimaryKeyConstraint(type=ConstraintType.primary_key, name=None, columns=["n"])
        assert synthesize_constraint_name(pk_rely, "child") != synthesize_constraint_name(
            pk_plain, "child"
        )


class TestConstraintsSupported:
    @pytest.mark.parametrize(
        "constraint_type, supported",
        [
            (ConstraintType.not_null, True),
            (ConstraintType.unique, False),
            (ConstraintType.primary_key, True),
            (ConstraintType.foreign_key, True),
            (ConstraintType.check, True),
            (ConstraintType.custom, True),
            ("invalid", False),
        ],
    )
    def test_supported__expected(self, constraint_type, supported):
        constraint = ColumnLevelConstraint(type=constraint_type)
        assert is_supported(constraint) == supported


class TestConstraintsEnforced:
    @pytest.mark.parametrize(
        "constraint_type, enforced",
        [
            (ConstraintType.not_null, True),
            (ConstraintType.unique, False),
            (ConstraintType.primary_key, False),
            (ConstraintType.foreign_key, False),
            (ConstraintType.check, True),
            (ConstraintType.custom, False),
            ("invalid", False),
        ],
    )
    def test_enforced__expected(self, constraint_type, enforced):
        constraint = ColumnLevelConstraint(type=constraint_type)
        assert is_enforced(constraint) == enforced


class TestParseConstraint:
    @pytest.mark.parametrize(
        "type, expectedType",
        [
            ("check", CheckConstraint),
            ("custom", CustomConstraint),
            ("primary_key", PrimaryKeyConstraint),
            ("foreign_key", ForeignKeyConstraint),
        ],
    )
    def test_parse_constraint__valid_column(self, type, expectedType):
        raw_constraint = {
            "type": type,
            "expression": "1 = 1",
            "name": "my_constraint",
        }
        if type not in ["not_null", "unique"]:
            raw_constraint["columns"] = ["id"]
        constraint = parse_constraint(raw_constraint)
        assert isinstance(constraint, expectedType)

    def test_parse_constraint__invalid_constraint(self):
        raw_constraint = {"type": None}
        with pytest.raises(DbtValidationError, match="Could not parse constraint"):
            parse_constraint(raw_constraint)


class TestProcessConstraint:
    def test_process_constraint__valid_constraint(self):
        constraint = CheckConstraint(type=ConstraintType.check, expression="1 = 1")
        assert process_constraint(constraint) == constraint.render()

    def test_process_constraint__invalid_constraint(self):
        constraint = ColumnLevelConstraint(type=ConstraintType.unique)
        assert process_constraint(constraint) is None


class TestValidateConstraint:
    @pytest.fixture
    def pk_constraint(self):
        return ColumnLevelConstraint(
            type=ConstraintType.primary_key, warn_unsupported=True, warn_unenforced=True
        )

    def test_validate_constraint__custom(self):
        constraint = ColumnLevelConstraint(type=ConstraintType.custom)
        assert validate_constraint(constraint) is True

    def test_validate_constraint__supported(self, pk_constraint):
        assert validate_constraint(pk_constraint) is True

    @patch("dbt.adapters.databricks.constraints.warn_or_error")
    def test_validate_constraint__unsupported(self, _):
        with patch("dbt.adapters.databricks.constraints.ConstraintNotSupported") as mock_warn:
            constraint = ColumnLevelConstraint(type=ConstraintType.unique)
            assert validate_constraint(constraint) is False
            mock_warn.assert_called_with(
                constraint=constraint.type.value, adapter="DatabricksAdapter"
            )

    @patch("dbt.adapters.databricks.constraints.warn_or_error")
    def test_validate_constraint__unenforced(self, _, pk_constraint):
        with patch("dbt.adapters.databricks.constraints.ConstraintNotEnforced") as mock_warn:
            assert validate_constraint(pk_constraint) is True
            mock_warn.assert_called_with(
                constraint=pk_constraint.type.value, adapter="DatabricksAdapter"
            )


class TestParseConstraints:
    def test_parse_column_constraints__empty(self):
        assert (set(), []) == parse_column_constraints([])

    def test_parse_column_constraints__not_nulls(self):
        columns = [{"name": "id", "constraints": [{"type": "not_null"}]}]
        assert ({"id"}, []) == parse_column_constraints(columns)

    def test_parse_column_constraints__model_constraints(self):
        columns = [{"name": "id", "constraints": [{"type": "primary_key"}]}]
        assert (
            set(),
            [PrimaryKeyConstraint(type=ConstraintType.primary_key, columns=["id"])],
        ) == parse_column_constraints(columns)

    def test_parse_column_constraints__both(self):
        columns = [{"name": "id", "constraints": [{"type": "primary_key"}, {"type": "not_null"}]}]
        assert (
            {"id"},
            [PrimaryKeyConstraint(type=ConstraintType.primary_key, columns=["id"])],
        ) == parse_column_constraints(columns)

    def test_parse_model_constraints__empty(self):
        assert (set(), []) == parse_model_constraints([])

    def test_parse_model_constraints__not_nulls_invalid(self):
        constraints = [{"type": "not_null"}]
        with pytest.raises(
            DbtValidationError, match="not_null constraint on model must have 'columns' defined"
        ):
            parse_model_constraints(constraints)

    def test_parse_model_constraints__not_null_single(self):
        constraints = [{"type": "not_null", "columns": ["id"]}]
        assert ({"id"}, []) == parse_model_constraints(constraints)

    def test_parse_model_constraints__not_nulls(self):
        constraints = [{"type": "not_null", "columns": ["id", "other"]}]
        assert ({"id", "other"}, []) == parse_model_constraints(constraints)

    def test_parse_model_constraints__model_constraints(self):
        columns = [{"type": "primary_key", "columns": ["id"]}]
        assert (
            set(),
            [PrimaryKeyConstraint(type=ConstraintType.primary_key, columns=["id"])],
        ) == parse_model_constraints(columns)

    def test_parse_model_constraints__both(self):
        columns = [
            {"type": "primary_key", "columns": ["id"]},
            {"type": "not_null", "columns": ["id"]},
        ]
        assert (
            {"id"},
            [PrimaryKeyConstraint(type=ConstraintType.primary_key, columns=["id"])],
        ) == parse_model_constraints(columns)

    def test_parse_constraints__empty(self):
        assert (set(), []) == parse_constraints([], [])

    def test_parse_constraints__not_nulls(self):
        columns = [{"name": "id", "constraints": [{"type": "not_null"}]}]
        constraints = [{"type": "not_null", "columns": ["id2"]}]
        assert ({"id", "id2"}, []) == parse_constraints(columns, constraints)

    def test_parse_constraints__constraints(self):
        columns = [{"name": "id", "constraints": [{"type": "primary_key"}]}]
        constraints = [{"type": "custom", "expression": "1 = 1"}]
        assert (
            set(),
            [
                PrimaryKeyConstraint(type=ConstraintType.primary_key, columns=["id"]),
                CustomConstraint(type=ConstraintType.custom, expression="1 = 1"),
            ],
        ) == parse_constraints(columns, constraints)


class TestParseColumnsAndConstraintsGate:
    @staticmethod
    def _existing_columns():
        return [DatabricksColumn(column="id", dtype="int")]

    @staticmethod
    def _model_columns_with_fk():
        return {
            "id": {
                "name": "id",
                "data_type": "int",
                "constraints": [
                    {"type": "not_null"},
                    {
                        "type": "foreign_key",
                        "name": "fk_id",
                        "to": "parent",
                        "to_columns": ["id"],
                    },
                ],
            }
        }

    def test_skips_column_constraints_when_not_enforced(self):
        _, parsed = DatabricksAdapter.parse_columns_and_constraints(
            self._existing_columns(),
            self._model_columns_with_fk(),
            [],
            contract_enforced=False,
        )
        assert parsed == []

    def test_skips_column_not_null_when_not_enforced(self):
        enriched, _ = DatabricksAdapter.parse_columns_and_constraints(
            self._existing_columns(),
            self._model_columns_with_fk(),
            [],
            contract_enforced=False,
        )
        assert all(not getattr(col, "not_null", False) for col in enriched)

    def test_parses_column_constraints_when_enforced(self):
        _, parsed = DatabricksAdapter.parse_columns_and_constraints(
            self._existing_columns(),
            self._model_columns_with_fk(),
            [],
            contract_enforced=True,
        )
        assert len(parsed) == 1
        assert isinstance(parsed[0], ForeignKeyConstraint)
        assert parsed[0].name == "fk_id"
        assert parsed[0].columns == ["id"]

    def test_defaults_to_not_enforced(self):
        _, parsed = DatabricksAdapter.parse_columns_and_constraints(
            self._existing_columns(),
            self._model_columns_with_fk(),
            [],
        )
        assert parsed == []

    @patch("dbt.adapters.databricks.impl.logger")
    def test_logs_info_when_constraints_skipped(self, mock_logger):
        DatabricksAdapter.parse_columns_and_constraints(
            self._existing_columns(),
            self._model_columns_with_fk(),
            [],
            contract_enforced=False,
            model_name="my_model",
        )
        mock_logger.info.assert_called_once()

    @patch("dbt.adapters.databricks.impl.logger")
    def test_no_log_when_no_constraints_declared(self, mock_logger):
        DatabricksAdapter.parse_columns_and_constraints(
            self._existing_columns(),
            {"id": {"name": "id", "data_type": "int"}},
            [],
            contract_enforced=False,
            model_name="my_model",
        )
        mock_logger.info.assert_not_called()

    @patch("dbt.adapters.databricks.impl.logger")
    def test_no_skip_log_when_enforced(self, mock_logger):
        DatabricksAdapter.parse_columns_and_constraints(
            self._existing_columns(),
            self._model_columns_with_fk(),
            [],
            contract_enforced=True,
            model_name="my_model",
        )
        mock_logger.info.assert_not_called()
