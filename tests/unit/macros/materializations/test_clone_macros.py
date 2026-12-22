import json
from unittest.mock import Mock

import pytest
from dbt_common.clients.jinja import get_environment
from dbt_common.exceptions.macros import MacroReturn
from jinja2 import FileSystemLoader

from dbt.adapters.databricks import constants
from dbt.adapters.databricks.relation import DatabricksRelation
from tests.unit.macros.base import MacroTestBase
from tests.unit.utils import unity_relation


@pytest.mark.parametrize("source_schema", ["prod", "PROD", "staging"])
def test_full_refresh_skips_only_self_clones(source_schema):
    target = DatabricksRelation.create(database="main", schema="prod", identifier="orders")
    source = DatabricksRelation.create(database="main", schema=source_schema, identifier="orders")
    env = get_environment()
    env.loader = FileSystemLoader("dbt/include/databricks/macros/materializations/clone")
    drops = []

    def load_cached_relation(relation):
        return relation.incorporate(type="table")

    def macro_return(value):
        raise MacroReturn(value)

    template = env.get_template(
        "clone.sql",
        globals={
            "this": target,
            "defer_relation": source,
            "flags": {"FULL_REFRESH": True},
            "load_cached_relation": load_cached_relation,
            "log": lambda *args, **kwargs: None,
            "return": macro_return,
            "adapter": {"resolve_file_format": lambda config: "delta"},
            "config": {},
            "can_clone_table": lambda: True,
            "clone_source_has_policies": lambda relation: False,
            "clone_requires_drop": lambda relation: True,
            "drop_relation_if_exists": lambda relation: drops.append(relation),
            "statement": lambda name, caller: "",
            "should_revoke": lambda *args, **kwargs: False,
            "apply_grants": lambda *args, **kwargs: None,
            "persist_docs": lambda *args: None,
        },
    )
    with pytest.raises(MacroReturn) as result:
        template.module.dbt_macro__materialization_clone_databricks()

    if source_schema == "staging":
        assert drops == [target.incorporate(type="table")]
    else:
        assert result.value.value == {"relations": []}
        assert not drops


class TestCloneStrategies(MacroTestBase):
    t_location_root = "/mnt/root_dev/"

    def render_clone_macro(self, template_bundle, macro, s_relation, t_relation) -> str:
        external_path = f"{self.t_location_root}{template_bundle.relation.identifier}"
        adapter_mock = template_bundle.template.globals["adapter"]
        adapter_mock.compute_external_path.return_value = external_path
        return self.run_macro(
            template_bundle.template,
            macro,
            t_relation,
            s_relation,
        )

    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "strategies.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros/materializations/clone", "macros/relations", "macros"]

    @pytest.fixture(scope="class")
    def databricks_template_names(self) -> list:
        return ["location.sql"]

    @pytest.fixture
    def s_relation(self):
        relation = Mock()
        relation.database = "some_database"
        relation.schema = "some_schema_prod"
        relation.identifier = "some_table"
        relation.render = Mock(return_value="`some_database`.`some_schema_prod`.`some_table`")
        relation.without_identifier = Mock(return_value="`some_database`.`some_schema_prod`")
        relation.type = "table"
        return relation

    @pytest.fixture
    def catalog_relation(self, template_bundle):
        t_relation = unity_relation(
            file_format=constants.DELTA_FILE_FORMAT,
            location_root=self.t_location_root,
            location_path=template_bundle.relation.identifier,
        )
        template_bundle.context["adapter"].build_catalog_relation.return_value = t_relation
        return t_relation

    def test_create_or_replace_clone(self, template_bundle, s_relation):
        sql = self.render_clone_macro(
            template_bundle,
            "databricks__create_or_replace_clone",
            s_relation,
            template_bundle.relation,
        )

        expected = self.clean_sql(
            "create or replace "
            f"table {template_bundle.relation.render()} "
            f"shallow clone {s_relation.render()}"
        )

        assert expected == sql

    def test_create_or_replace_clone_external(self, template_bundle, catalog_relation, s_relation):
        sql = self.render_clone_macro(
            template_bundle,
            "create_or_replace_clone_external",
            s_relation,
            template_bundle.relation,
        )

        expected = self.clean_sql(
            "create or replace "
            f"table {template_bundle.relation.render()} "
            f"shallow clone {s_relation.render()} "
            f"location '{catalog_relation.location}'"
        )

        assert expected == sql


class TestCloneRequiresDrop(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "strategies.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros/materializations/clone", "macros/relations", "macros"]

    def _relation(self, is_table=True, is_shallow_clone=False, databricks_table_type="managed"):
        relation = Mock(spec=DatabricksRelation)
        relation.is_table = is_table
        relation.is_shallow_clone = is_shallow_clone
        relation.databricks_table_type = databricks_table_type
        return relation

    def _requires_drop(self, template_bundle, existing_relation):
        rendered = self.run_macro_raw(
            template_bundle.template, "clone_requires_drop", existing_relation
        )
        return rendered.strip()

    def test_no_existing_relation_does_not_require_drop(self, template_bundle):
        assert self._requires_drop(template_bundle, None) == "False"

    def test_managed_table_requires_drop(self, template_bundle):
        # A regular UC table cannot become a shallow clone via `create or replace`.
        relation = self._relation(is_table=True, is_shallow_clone=False)
        assert self._requires_drop(template_bundle, relation) == "True"

    def test_external_table_requires_drop(self, template_bundle):
        # Known UC external tables hit the same UPDATE_TABLE_TYPE constraint as managed.
        relation = self._relation(
            is_table=True, is_shallow_clone=False, databricks_table_type="external"
        )
        assert self._requires_drop(template_bundle, relation) == "True"

    def test_view_requires_drop(self, template_bundle):
        relation = self._relation(is_table=False, is_shallow_clone=False)
        assert self._requires_drop(template_bundle, relation) == "True"

    def test_existing_shallow_clone_does_not_require_drop(self, template_bundle):
        # A clone->clone replace is a legal in-place `create or replace`.
        relation = self._relation(
            is_table=True, is_shallow_clone=True, databricks_table_type="managed_shallow_clone"
        )
        assert self._requires_drop(template_bundle, relation) == "False"

    def test_unknown_table_type_does_not_require_drop(self, template_bundle):
        # Hive Metastore listing never populates databricks_table_type; dropping would
        # reset Delta history and break in-place full-refresh shallow clones.
        relation = self._relation(is_table=True, is_shallow_clone=False, databricks_table_type=None)
        assert self._requires_drop(template_bundle, relation) == "False"


class TestCloneSourceHasPolicies(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "strategies.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros/materializations/clone", "macros/relations", "macros"]

    @pytest.fixture
    def source(self):
        relation = Mock(spec=DatabricksRelation)
        relation.database = "Main"
        relation.schema = "Prod"
        relation.identifier = "Orders"
        relation.is_hive_metastore = Mock(return_value=False)
        return relation

    def test_policies_sql_reads_row_filters_and_column_masks(self, template_bundle, source):
        sql = self.run_macro(template_bundle.template, "clone_source_policies_sql", source)

        expected = self.clean_sql(
            "select 1 from `Main`.`information_schema`.`row_filters` "
            "where table_catalog = 'main' and table_schema = 'prod' and table_name = 'orders' "
            "union all "
            "select 1 from `Main`.`information_schema`.`column_masks` "
            "where table_catalog = 'main' and table_schema = 'prod' and table_name = 'orders'"
        )
        assert sql == expected

    def test_hive_metastore_source_skips_the_lookup(self, template_bundle, source):
        # Hive metastore has no information_schema policy views to query.
        source.is_hive_metastore.return_value = True
        load_result = Mock()
        template_bundle.context["load_result"] = load_result

        rendered = self.run_macro_raw(template_bundle.template, "clone_source_has_policies", source)

        assert rendered.strip() == "False"
        load_result.assert_not_called()

    def _has_policies(self, template_bundle, source, *, use_json, capability, metadata=None):
        context = template_bundle.context
        context["adapter"].behavior.use_describe_as_json_for_relation_metadata.no_warn = use_json
        context["adapter"].has_dbr_capability.return_value = capability
        describe = Mock(return_value=Mock(rows=[{"json_metadata": json.dumps(metadata or {})}]))
        context["describe_table_extended_as_json"] = describe
        context["fromjson"] = json.loads
        context["statement"] = Mock(return_value="")
        load_result = Mock(return_value=Mock(table=Mock(rows=[(1,)])))
        context["load_result"] = load_result
        rendered = self.run_macro_raw(template_bundle.template, "clone_source_has_policies", source)
        return rendered.strip(), describe, load_result

    @pytest.mark.parametrize(
        "metadata, expected",
        [
            ({"row_filter": {"column_names": ["region"]}}, "True"),
            ({"column_masks": [{"column_name": "password"}]}, "True"),
            ({}, "False"),
            ({"row_filter": None, "column_masks": []}, "False"),
        ],
    )
    def test_describe_json_reads_policies_when_enabled(
        self, template_bundle, source, metadata, expected
    ):
        has_policies, describe, load_result = self._has_policies(
            template_bundle, source, use_json=True, capability=True, metadata=metadata
        )

        assert has_policies == expected
        describe.assert_called_once_with(source)
        load_result.assert_not_called()

    @pytest.mark.parametrize("use_json, capability", [(False, True), (True, False)])
    def test_information_schema_fallback(self, template_bundle, source, use_json, capability):
        has_policies, describe, load_result = self._has_policies(
            template_bundle, source, use_json=use_json, capability=capability
        )

        assert has_policies == "True"
        describe.assert_not_called()
        load_result.assert_called_once_with("clone_source_policies")
