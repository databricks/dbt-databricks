from unittest.mock import Mock

import pytest
from dbt_common.clients.jinja import MaterializationExtension
from dbt_common.exceptions.macros import MacroReturn

from dbt.adapters.databricks.relation import DatabricksRelation
from tests.unit.macros.base import MacroTestBase


class TestRelationShouldBeAltered(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self):
        return "materializations/view.sql"

    @pytest.fixture
    def databricks_env(self, macro_folders_to_load):
        databricks_env = MacroTestBase.databricks_env.__wrapped__(self, macro_folders_to_load)
        databricks_env.add_extension(MaterializationExtension)
        return databricks_env

    @pytest.fixture
    def default_context(self):
        context = MacroTestBase.default_context.__wrapped__(self)

        def macro_return(value):
            raise MacroReturn(value)

        def compiler_error(message):
            raise ValueError(message)

        context["should_full_refresh"] = Mock(return_value=False)
        context["return"] = macro_return
        context["exceptions"].raise_compiler_error.side_effect = compiler_error
        return context

    @pytest.mark.parametrize(
        "existing_type,target_type,update_via_alter,full_refresh,expected",
        [
            pytest.param("view", "view", True, False, True, id="matching-views"),
            pytest.param(
                "metric_view", "metric_view", True, False, True, id="matching-metric-views"
            ),
            pytest.param("metric_view", "view", True, False, False, id="metric-view-to-view"),
            pytest.param("view", "metric_view", True, False, False, id="view-to-metric-view"),
            pytest.param("table", "view", True, False, False, id="table-to-view"),
            pytest.param("view", "view", False, False, False, id="alter-disabled"),
            pytest.param("view", "view", True, True, False, id="full-refresh"),
        ],
    )
    def test_alter_eligibility(
        self,
        template_bundle,
        config,
        context,
        existing_type,
        target_type,
        update_via_alter,
        full_refresh,
        expected,
    ):
        config["view_update_via_alter"] = update_via_alter
        context["should_full_refresh"].return_value = full_refresh
        existing = DatabricksRelation.create(
            database="catalog", schema="schema", identifier="model", type=existing_type
        )
        target = existing.incorporate(type=target_type)
        with pytest.raises(MacroReturn) as result:
            self.run_macro_raw(
                template_bundle.template, "relation_should_be_altered", existing, target
            )
        assert result.value.value is expected

    def test_hive_metastore_alter_rejected(self, template_bundle, config):
        config["view_update_via_alter"] = True
        relation = DatabricksRelation.create(
            database="hive_metastore", schema="schema", identifier="model", type="view"
        )
        with pytest.raises(ValueError, match="Cannot update a view in the Hive metastore"):
            self.run_macro_raw(
                template_bundle.template, "relation_should_be_altered", relation, relation
            )


class TestCreateViewAs(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "create.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros", "macros/relations/view"]

    @pytest.fixture(scope="class")
    def databricks_template_names(self) -> list:
        return ["relations/components/schema_mode.sql"]

    def render_create_view_as(self, template_bundle, sql="select 1"):
        return self.run_macro(
            template_bundle.template,
            "databricks__create_view_as",
            template_bundle.relation,
            sql,
        )

    def test_macros_create_view_as_tblproperties(self, config, template_bundle):
        config["tblproperties"] = {"tblproperties_to_view": "true"}
        template_bundle.context["flags"] = Mock(WHICH="run")
        template_bundle.context["get_columns_in_query"] = Mock(return_value=[])
        template_bundle.context["column_mask_exists"] = Mock(return_value=False)
        template_bundle.context["column_tags_exist"] = Mock(return_value=False)
        template_bundle.context["row_filter_exists"] = Mock(return_value=False)

        sql = self.render_create_view_as(template_bundle)
        expected = (
            f"create or replace view {template_bundle.relation.render()} "
            "tblproperties ('tblproperties_to_view' = 'true') as (select 1)"
        )

        assert sql == expected

    @pytest.mark.parametrize(
        "schema_mode, clause",
        [
            ("binding", "with schema binding"),
            ("COMPENSATION", "with schema compensation"),
            ("type  evolution", "with schema type evolution"),
            ("Evolution", "with schema evolution"),
        ],
    )
    def test_macros_create_view_as_schema_mode(self, config, template_bundle, schema_mode, clause):
        config["schema_mode"] = schema_mode
        template_bundle.context["flags"] = Mock(WHICH="run")
        template_bundle.context["get_columns_in_query"] = Mock(return_value=[])
        template_bundle.context["column_mask_exists"] = Mock(return_value=False)
        template_bundle.context["row_filter_exists"] = Mock(return_value=False)

        sql = self.render_create_view_as(template_bundle)
        relation = template_bundle.relation.render()
        expected = f"create or replace view {relation} {clause} as (select 1)"

        assert sql == expected

    def test_macros_create_view_as_invalid_schema_mode(self, config, template_bundle):
        config["schema_mode"] = "strict"
        template_bundle.context["flags"] = Mock(WHICH="run")
        template_bundle.context["get_columns_in_query"] = Mock(return_value=[])
        template_bundle.context["column_mask_exists"] = Mock(return_value=False)
        template_bundle.context["row_filter_exists"] = Mock(return_value=False)
        template_bundle.context["exceptions"].raise_compiler_error.side_effect = ValueError

        with pytest.raises(ValueError):
            self.render_create_view_as(template_bundle)

        template_bundle.context["exceptions"].raise_compiler_error.assert_called_once_with(
            "Invalid schema_mode 'strict'. Expected one of: binding, compensation, type evolution,"
            " evolution."
        )

    @pytest.mark.parametrize(
        "which, materialized, policies_rejected, contract_asserted",
        [
            ("run", "view", True, True),
            ("clone", "view", True, False),
            ("clone", "materialized_view", False, False),
            ("clone", "streaming_table", False, False),
            ("clone", "table", False, False),
            ("clone", "incremental", False, False),
        ],
    )
    def test_validate_view_model_under_clone(
        self, config, template_bundle, which, materialized, policies_rejected, contract_asserted
    ):
        config["contract"] = Mock(enforced=True)
        template_bundle.context["flags"] = Mock(WHICH=which)
        template_bundle.context["model"].config.materialized = materialized
        template_bundle.context["column_mask_exists"] = Mock(return_value=True)
        template_bundle.context["row_filter_exists"] = Mock(return_value=True)
        assert_columns = Mock(return_value="")
        template_bundle.context["get_assert_columns_equivalent"] = assert_columns

        self.run_macro(template_bundle.template, "validate_view_model", "select 1")

        raise_error = template_bundle.context["exceptions"].raise_compiler_error
        raised = [call.args[0] for call in raise_error.call_args_list]
        messages = [
            "Column masks are not supported for views.",
            "Row filters are not supported for views.",
        ]
        assert raised == (messages if policies_rejected else [])
        assert assert_columns.called is contract_asserted


class TestAlterView(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "alter.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros", "macros/relations/view"]

    @pytest.fixture(autouse=True, scope="function")
    def mocks(self, context):
        context["apply_tags"] = Mock()
        context["apply_tblproperties"] = Mock()
        context["alter_query"] = Mock()
        context["alter_column_comments"] = Mock()
        context["config"].persist_column_docs = Mock(return_value=False)
        context["apply_column_tags"] = Mock()
        context["alter_schema_mode"] = Mock()

    @staticmethod
    def persist_id_comment(context):
        context["config"].persist_column_docs = Mock(return_value=True)
        context["model"].columns = {"id": Mock()}
        context["adapter"].get_persist_doc_columns = Mock(
            return_value={"id": {"name": "id", "description": "Updated id"}}
        )

    def render_alter_view(self, template_bundle, changes):
        return self.run_macro(
            template_bundle.template,
            "alter_view",
            template_bundle.relation,
            changes,
        )

    def test_macros__alter_view_empty_changes(self, context, template_bundle):
        self.render_alter_view(template_bundle, {})
        context["apply_tags"].assert_not_called()
        context["apply_tblproperties"].assert_not_called()
        context["alter_query"].assert_not_called()

    def test_macros__alter_view_with_tags(self, context, template_bundle):
        self.render_alter_view(template_bundle, {"tags": Mock()})
        context["apply_tags"].assert_called_once()
        context["apply_tblproperties"].assert_not_called()
        context["alter_query"].assert_not_called()

    def test_macros__alter_view_with_tblproperties(self, context, template_bundle):
        self.render_alter_view(template_bundle, {"tblproperties": Mock()})
        context["apply_tags"].assert_not_called()
        context["apply_tblproperties"].assert_called_once()
        context["alter_query"].assert_not_called()

    def test_macros__alter_view_with_query(self, context, template_bundle):
        self.render_alter_view(template_bundle, {"query": Mock()})
        context["apply_tags"].assert_not_called()
        context["apply_tblproperties"].assert_not_called()
        context["alter_query"].assert_called_once()

    def test_macros__alter_view_with_query_reapplies_column_comments(
        self, context, template_bundle
    ):
        self.persist_id_comment(context)
        self.render_alter_view(template_bundle, {"query": Mock()})
        context["alter_query"].assert_called_once()
        context["alter_column_comments"].assert_called_once_with(
            template_bundle.relation, {"id": "Updated id"}
        )

    def test_macros__alter_view_with_column_comments(self, context, template_bundle):
        self.render_alter_view(template_bundle, {"column_comments": Mock()})
        context["alter_column_comments"].assert_called_once()

    def test_macros__alter_view_with_query_skips_column_comment_diff(
        self, context, template_bundle
    ):
        self.persist_id_comment(context)
        self.render_alter_view(template_bundle, {"query": Mock(), "column_comments": Mock()})
        context["alter_column_comments"].assert_called_once_with(
            template_bundle.relation, {"id": "Updated id"}
        )

    def test_macros__alter_view_with_column_tags(self, context, template_bundle):
        column_tags = Mock()
        self.render_alter_view(template_bundle, {"column_tags": column_tags})
        context["apply_tags"].assert_not_called()
        context["apply_tblproperties"].assert_not_called()
        context["alter_query"].assert_not_called()
        context["apply_column_tags"].assert_called_once_with(template_bundle.relation, column_tags)

    def test_macros__alter_view_with_schema_mode(self, config, context, template_bundle):
        config["schema_mode"] = "evolution"
        self.render_alter_view(template_bundle, {"schema_mode": Mock()})
        context["alter_query"].assert_not_called()
        context["alter_schema_mode"].assert_called_once_with(template_bundle.relation, "evolution")

    def test_macros__alter_view_with_query_reapplies_schema_mode(
        self, config, context, template_bundle
    ):
        config["schema_mode"] = "evolution"
        self.render_alter_view(template_bundle, {"query": Mock()})
        context["alter_query"].assert_called_once()
        context["alter_schema_mode"].assert_called_once_with(template_bundle.relation, "evolution")

    def test_macros__alter_view_with_query_without_schema_mode(self, context, template_bundle):
        self.render_alter_view(template_bundle, {"query": Mock()})
        context["alter_schema_mode"].assert_not_called()


class TestSchemaModeMacros(MacroTestBase):
    @pytest.fixture(scope="class")
    def template_name(self) -> str:
        return "schema_mode.sql"

    @pytest.fixture(scope="class")
    def macro_folders_to_load(self) -> list:
        return ["macros/relations/components", "macros"]

    def test_get_alter_schema_mode_sql(self, template_bundle):
        sql = self.render_bundle(template_bundle, "get_alter_schema_mode_sql", "type evolution")
        expected = f"alter view {template_bundle.relation.render()} with schema type evolution"

        assert sql == expected

    def test_schema_mode_clause__not_configured(self, template_bundle):
        assert self.run_macro(template_bundle.template, "schema_mode_clause") == ""
