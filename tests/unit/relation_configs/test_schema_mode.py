from unittest.mock import Mock

import pytest
from agate import Table

from dbt.adapters.databricks.relation_configs.schema_mode import (
    SchemaModeConfig,
    SchemaModeProcessor,
)


def describe_extended(*detail_rows):
    return {
        "describe_extended": Table(
            rows=[
                ["col_a", "int", None],
                [None, None, None],
                ["# Detailed Table Information", None, None],
                ["Catalog", "main", None],
                ["Type", "VIEW", None],
                ["View Text", "select 1 as col_a", None],
                *detail_rows,
            ],
            column_names=["col_name", "data_type", "comment"],
        )
    }


class TestSchemaModeProcessor:
    @pytest.mark.parametrize(
        "mode, expected",
        [
            ("BINDING", "BINDING"),
            ("COMPENSATION", "COMPENSATION"),
            ("TYPE EVOLUTION", "TYPE EVOLUTION"),
            ("EVOLUTION", "EVOLUTION"),
        ],
    )
    def test_from_results(self, mode, expected):
        results = describe_extended(["View Schema Mode", mode, None])
        assert SchemaModeProcessor.from_relation_results(results) == SchemaModeConfig(
            schema_mode=expected
        )

    def test_from_results__no_schema_mode(self):
        assert SchemaModeProcessor.from_relation_results(describe_extended()) == SchemaModeConfig()

    @pytest.mark.parametrize(
        "mode, expected",
        [
            ("evolution", "EVOLUTION"),
            ("Type  Evolution", "TYPE EVOLUTION"),
            (" binding ", "BINDING"),
            (None, None),
            ("", None),
        ],
    )
    def test_from_relation_config(self, mode, expected):
        model_node = Mock()
        model_node.config.extra = {"schema_mode": mode}
        assert SchemaModeProcessor.from_relation_config(model_node) == SchemaModeConfig(
            schema_mode=expected
        )

    def test_from_relation_config__not_set(self):
        model_node = Mock()
        model_node.config.extra = {}
        assert SchemaModeProcessor.from_relation_config(model_node) == SchemaModeConfig()


class TestSchemaModeConfig:
    def test_get_diff__changed(self):
        config = SchemaModeConfig(schema_mode="EVOLUTION")
        assert config.get_diff(SchemaModeConfig(schema_mode="COMPENSATION")) == config

    def test_get_diff__unchanged(self):
        config = SchemaModeConfig(schema_mode="EVOLUTION")
        assert config.get_diff(SchemaModeConfig(schema_mode="EVOLUTION")) is None

    def test_get_diff__existing_unknown(self):
        config = SchemaModeConfig(schema_mode="BINDING")
        assert config.get_diff(SchemaModeConfig()) == config

    def test_get_diff__not_configured(self):
        assert SchemaModeConfig().get_diff(SchemaModeConfig(schema_mode="EVOLUTION")) is None
