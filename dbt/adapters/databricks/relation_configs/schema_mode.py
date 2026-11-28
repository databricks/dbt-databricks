from typing import ClassVar, Optional

from dbt.adapters.contracts.relation import RelationConfig
from dbt.adapters.relation_configs.config_base import RelationResults

from dbt.adapters.databricks.relation_configs import base
from dbt.adapters.databricks.relation_configs.base import (
    DatabricksComponentConfig,
    DatabricksComponentProcessor,
)


def _normalize(schema_mode: Optional[str]) -> Optional[str]:
    if not schema_mode:
        return None
    return " ".join(str(schema_mode).split()).upper()


class SchemaModeConfig(DatabricksComponentConfig):
    """Component encapsulating the schema binding mode of a view (WITH SCHEMA ...)."""

    schema_mode: Optional[str] = None

    def get_diff(self, other: "SchemaModeConfig") -> Optional["SchemaModeConfig"]:
        if self.schema_mode and self.schema_mode != other.schema_mode:
            return self
        return None


class SchemaModeProcessor(DatabricksComponentProcessor[SchemaModeConfig]):
    name: ClassVar[str] = "schema_mode"

    @classmethod
    def from_relation_results(cls, results: RelationResults) -> SchemaModeConfig:
        table = results["describe_extended"]
        for row in table:
            if row[0] == "View Schema Mode":
                return SchemaModeConfig(schema_mode=_normalize(row[1]))
        return SchemaModeConfig()

    @classmethod
    def from_relation_config(cls, relation_config: RelationConfig) -> SchemaModeConfig:
        schema_mode = base.get_config_value(relation_config, "schema_mode")
        return SchemaModeConfig(schema_mode=_normalize(schema_mode))
