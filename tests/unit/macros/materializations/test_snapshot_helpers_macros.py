import pytest

from dbt.adapters.databricks.relation import DatabricksRelation
from tests.unit.macros.base import MacroTestBase


class TestRefreshSnapshotSources(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "snapshot_helpers.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros/materializations", "macros"]

    @pytest.fixture
    def statements(self, context) -> list:
        executed: list = []

        def statement(name=None, caller=None, **kwargs):
            executed.append(self.clean_sql(caller()))
            return ""

        context["statement"] = statement
        return executed

    def render(self, template, context, depends_on: list, sources: dict) -> None:
        model = {"depends_on": {"nodes": depends_on}}
        context["graph"] = {"sources": sources}
        context["api"].Relation.create = DatabricksRelation.create
        template.module.refresh_snapshot_sources(model)

    def test_refreshes_each_upstream_source(self, template, context, statements):
        self.render(
            template,
            context,
            depends_on=["source.proj.lake.orders", "model.proj.stg", "source.proj.lake.items"],
            sources={
                "source.proj.lake.orders": {
                    "database": "hive_metastore",
                    "schema": "lake",
                    "identifier": "orders",
                },
                "source.proj.lake.items": {
                    "database": "hive_metastore",
                    "schema": "lake",
                    "identifier": "items_parquet",
                },
            },
        )

        assert statements == [
            "refresh table `hive_metastore`.`lake`.`orders`",
            "refresh table `hive_metastore`.`lake`.`items_parquet`",
        ]

    def test_no_refresh_without_sources(self, template, context, statements):
        self.render(template, context, depends_on=["model.proj.stg"], sources={})

        assert statements == []
