from unittest.mock import Mock

import pytest
from agate import Table

from dbt.adapters.databricks.relation_configs.column_mask import (
    ColumnMaskConfig,
    ColumnMaskProcessor,
)


class TestColumnMaskProcessor:
    def test_from_relation_results__none(self):
        results = {
            "column_masks": Table(
                rows=[], column_names=["column_name", "mask_name", "using_columns"]
            )
        }
        spec = ColumnMaskProcessor.from_relation_results(results)
        assert spec == ColumnMaskConfig(set_column_masks={})

    def test_from_relation_results__some(self):
        results = {
            "column_masks": Table(
                rows=[
                    ["col1", "mask1", None],
                    ["col2", "mask2", "col1"],
                ],
                column_names=["column_name", "mask_name", "using_columns"],
            )
        }
        spec = ColumnMaskProcessor.from_relation_results(results)
        assert spec == ColumnMaskConfig(
            set_column_masks={
                "col1": {"function": "mask1"},
                "col2": {"function": "mask2", "using_columns": "col1"},
            }
        )

    def test_from_relation_config__none(self):
        model = Mock()
        model.columns = {}
        spec = ColumnMaskProcessor.from_relation_config(model)
        assert spec == ColumnMaskConfig(set_column_masks={})

    def test_from_relation_config__with_masks(self):
        model = Mock()
        model.database = "db"
        model.schema = "schema"
        model.columns = {
            "col1": {"_extra": {"column_mask": {"function": "mask1"}}},
            "col2": {"_extra": {"column_mask": {"function": "mask2", "using_columns": "col3"}}},
            "col3": {"_extra": {}},
        }
        spec = ColumnMaskProcessor.from_relation_config(model)
        assert spec == ColumnMaskConfig(
            set_column_masks={
                "col1": {"function": "`db`.`schema`.`mask1`"},
                "col2": {"function": "`db`.`schema`.`mask2`", "using_columns": "col3"},
            }
        )


class TestColumnMaskConfig:
    def test_get_diff__empty_and_some_exist(self):
        config = ColumnMaskConfig(set_column_masks={})
        other = ColumnMaskConfig(set_column_masks={"col1": {"function": "mask1"}})
        diff = config.get_diff(other)
        assert diff == ColumnMaskConfig(set_column_masks={}, unset_column_masks=["col1"])

    def test_get_diff__some_new_and_empty_existing(self):
        config = ColumnMaskConfig(set_column_masks={"col1": {"function": "mask1"}})
        other = ColumnMaskConfig(set_column_masks={})
        diff = config.get_diff(other)
        assert diff == ColumnMaskConfig(
            set_column_masks={"col1": {"function": "mask1"}}, unset_column_masks=[]
        )

    def test_get_diff__mixed_case(self):
        config = ColumnMaskConfig(
            set_column_masks={
                "col1": {"function": "mask1"},
                "col2": {"function": "mask2"},
            }
        )
        other = ColumnMaskConfig(
            set_column_masks={
                "col2": {"function": "mask3"},
                "col3": {"function": "mask4"},
            }
        )
        diff = config.get_diff(other)
        assert diff == ColumnMaskConfig(
            set_column_masks={
                "col1": {"function": "mask1"},
                "col2": {"function": "mask2"},
            },
            unset_column_masks=["col3"],
        )

    def test_get_diff__no_changes(self):
        config = ColumnMaskConfig(set_column_masks={"col1": {"function": "mask1"}})
        other = ColumnMaskConfig(set_column_masks={"col1": {"function": "mask1"}})
        diff = config.get_diff(other)
        assert diff is None

    @pytest.mark.parametrize(
        "function",
        ["db.schema.mask", "`db`.`schema`.`mask`", "DB.Schema.MASK", "`DB`.`Schema`.`MASK`"],
    )
    def test_get_diff__equivalent_function_names(self, function):
        config = ColumnMaskConfig(set_column_masks={"Col1": {"function": function}})
        other = ColumnMaskConfig(set_column_masks={"col1": {"function": "db.schema.mask"}})

        assert config.get_diff(other) is None
        assert other.get_diff(config) is None
        assert config.set_column_masks["Col1"]["function"] == function

    @pytest.mark.parametrize(
        "mask",
        [
            {"function": "`other`.`schema`.`mask`"},
            {"function": "`db`.`other`.`mask`"},
            {"function": "`db`.`schema`.`other`"},
            {"function": "`db`.`schema`.`mask`", "using_columns": "id"},
        ],
    )
    def test_get_diff__changed_mask_keeps_original_sql(self, mask):
        config = ColumnMaskConfig(set_column_masks={"Col1": mask})
        other = ColumnMaskConfig(set_column_masks={"col1": {"function": "db.schema.mask"}})

        assert config.get_diff(other) == config

    @pytest.mark.parametrize(
        "using_columns",
        ["id, 'VALUE'", "id, '`value`'", "other_id, 'value'", "'value', id"],
    )
    def test_get_diff__using_columns_changes_are_preserved(self, using_columns):
        config = ColumnMaskConfig(
            set_column_masks={
                "col1": {"function": "`DB`.`Schema`.`MASK`", "using_columns": using_columns}
            }
        )
        other = ColumnMaskConfig(
            set_column_masks={
                "col1": {"function": "db.schema.mask", "using_columns": "id, 'value'"}
            }
        )

        assert config.get_diff(other) == config

    def test_get_diff__processor_qualified_function_matches_server(self):
        model = Mock(database="db", schema="schema")
        model.columns = {
            "col1": {"_extra": {"column_mask": {"function": "Mask", "using_columns": "id"}}}
        }
        desired = ColumnMaskProcessor.from_relation_config(model)
        existing = ColumnMaskProcessor.from_relation_results(
            {
                "column_masks": Table(
                    rows=[["col1", "db.schema.mask", "id"]],
                    column_names=["column_name", "mask_name", "using_columns"],
                )
            }
        )

        assert desired.get_diff(existing) is None
