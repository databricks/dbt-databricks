from unittest.mock import Mock

from agate import Table

from dbt.adapters.databricks.relation_configs.column_comments import (
    ColumnCommentsConfig,
    ColumnCommentsProcessor,
)


class TestColumnCommentsProcessor:
    def test_from_relation_results__no_comments(self):
        results = {
            "describe_extended": Table(
                rows=[
                    ["col_a", "int", None],
                    ["col_b", "string", None],
                ],
                column_names=["col_name", "data_type", "comment"],
            )
        }
        config = ColumnCommentsProcessor.from_relation_results(results)
        assert config == ColumnCommentsConfig(comments={"col_a": "", "col_b": ""})

    def test_from_relation_results__with_comments(self):
        results = {
            "describe_extended": Table(
                rows=[
                    ["col_a", "int", "Comment for col_a"],
                    ["col_b", "string", None],
                ],
                column_names=["col_name", "data_type", "comment"],
            )
        }
        config = ColumnCommentsProcessor.from_relation_results(results)
        assert config == ColumnCommentsConfig(comments={"col_a": "Comment for col_a", "col_b": ""})

    def test_from_relation_results__hash_named_column_before_sections(self):
        results = {
            "describe_extended": Table(
                rows=[
                    ["p", "int", None],
                    ["#code", "string", "a code"],
                    ["# Partition Information", "", ""],
                    ["# col_name", "data_type", "comment"],
                    ["p", "int", None],
                    ["", "", ""],
                    ["# Detailed Table Information", "", ""],
                ],
                column_names=["col_name", "data_type", "comment"],
            )
        }
        config = ColumnCommentsProcessor.from_relation_results(results)
        assert config == ColumnCommentsConfig(comments={"p": "", "#code": "a code"})

    def test_from_relation_config__no_persist(self):
        model = Mock()
        model.columns = {"col1": {"description": "test"}}
        model.config.persist_docs = {}
        config = ColumnCommentsProcessor.from_relation_config(model)
        assert config == ColumnCommentsConfig(comments={"col1": "test"}, persist=False)

    def test_from_relation_config__with_persist(self):
        model = Mock()
        model.columns = {"col1": {"description": "test comment"}}
        model.config.persist_docs = {"columns": True}
        config = ColumnCommentsProcessor.from_relation_config(model)
        assert config == ColumnCommentsConfig(comments={"col1": "test comment"}, persist=True)

    def test_from_relation_config__columns_true_relation_false(self):
        model = Mock()
        model.columns = {"col1": {"description": "test comment"}}
        model.config.persist_docs = {"columns": True, "relation": False}
        config = ColumnCommentsProcessor.from_relation_config(model)
        assert config == ColumnCommentsConfig(comments={"col1": "test comment"}, persist=True)

    def test_from_relation_config__relation_true_columns_false(self):
        model = Mock()
        model.columns = {"col1": {"description": "test comment"}}
        model.config.persist_docs = {"relation": True, "columns": False}
        config = ColumnCommentsProcessor.from_relation_config(model)
        assert config == ColumnCommentsConfig(comments={"col1": "test comment"}, persist=False)


class TestColumnCommentsConfig:
    def test_get_diff__no_changes(self):
        config = ColumnCommentsConfig(
            comments={"col1": "comment1", "col2": "comment2"}, persist=True
        )
        other = ColumnCommentsConfig(comments={"col1": "comment1", "col2": "comment2"})
        diff = config.get_diff(other)
        assert diff is None

    def test_get_diff__with_changes(self):
        config = ColumnCommentsConfig(
            comments={"col1": "new comment", "col2": "comment2"}, persist=True
        )
        other = ColumnCommentsConfig(comments={"col1": "old comment", "col2": "comment2"})
        diff = config.get_diff(other)
        assert diff == ColumnCommentsConfig(comments={"`col1`": "new comment"}, persist=True)

    def test_get_diff__no_persist(self):
        config = ColumnCommentsConfig(comments={"col1": "new comment"}, persist=False)
        other = ColumnCommentsConfig(comments={"col1": "old comment"})
        diff = config.get_diff(other)
        assert diff is None

    def test_get_diff__case_mismatch_column_names(self):
        """Test that column name case mismatches are handled correctly."""
        # Config has lowercase column names (from YAML schema)
        config = ColumnCommentsConfig(
            comments={"account_id": "Account ID", "user_name": "User Name"}, persist=True
        )
        # Other has mixed case column names (from database)
        other = ColumnCommentsConfig(
            comments={"Account_ID": "Account ID", "User_Name": "User Name"}
        )
        # Should recognize these as the same columns and return no diff
        diff = config.get_diff(other)
        assert diff is None

    def test_get_diff__case_mismatch_with_actual_changes(self):
        """Test that real changes are detected even with case mismatches."""
        # Config has lowercase column names with new comment
        config = ColumnCommentsConfig(
            comments={"account_id": "New Account ID", "user_name": "User Name"}, persist=True
        )
        # Other has mixed case column names with old comment
        other = ColumnCommentsConfig(
            comments={"Account_ID": "Old Account ID", "User_Name": "User Name"}
        )
        # Should detect that account_id comment changed
        diff = config.get_diff(other)
        assert diff == ColumnCommentsConfig(
            comments={"`account_id`": "New Account ID"}, persist=True
        )

    def test_get_diff__skips_missing_column(self):
        config = ColumnCommentsConfig(
            comments={"col1": "new comment", "col2": "comment for missing column"}, persist=True
        )
        other = ColumnCommentsConfig(comments={"col1": "old comment"})
        diff = config.get_diff(other)
        assert diff == ColumnCommentsConfig(comments={"`col1`": "new comment"}, persist=True)
