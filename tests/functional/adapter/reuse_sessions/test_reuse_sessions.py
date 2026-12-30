import pytest
from dbt.tests import util

from tests.functional.adapter.reuse_sessions import fixtures


class ReuseSessionsMixin:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {**dbt_profile_target, "reuse_sessions": True, "threads": 1}


@pytest.mark.skip_profile("databricks_uc_sql_endpoint")
class TestSessionIsShared(ReuseSessionsMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "creates_temp_view.sql": fixtures.creates_temp_view_sql,
            "reads_temp_view.sql": fixtures.reads_temp_view_sql,
        }

    def test_next_model_sees_session_state(self, project):
        util.run_dbt(["run"])
        rows = project.run_sql("select id from {database}.{schema}.reads_temp_view", fetch="all")
        assert [tuple(row) for row in rows] == [(7,)]


@pytest.mark.skip_profile("databricks_uc_sql_endpoint")
class TestModelsAroundAFailure(ReuseSessionsMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "overwrite_partitions.sql": fixtures.overwrite_partitions_sql,
            "failing.sql": fixtures.failing_sql,
            "merged.sql": fixtures.merge_sql,
        }

    def test_models_sharing_a_thread_build_correctly(self, project):
        util.run_dbt(["run", "--full-refresh"], expect_pass=False)
        util.run_dbt(["run"], expect_pass=False)

        partitions = project.run_sql(
            "select id, part from {database}.{schema}.overwrite_partitions order by id", fetch="all"
        )
        merged = project.run_sql(
            "select id, run from {database}.{schema}.merged order by id", fetch="all"
        )
        assert [tuple(row) for row in partitions] == [(1, "a"), (20, "b")]
        assert [tuple(row) for row in merged] == [(1, 2), (2, 1), (20, 2)]
