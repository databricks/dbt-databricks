import gc
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from logging import Handler, LogRecord, getLogger
from typing import Any, Union

from dbt.adapters.events.logging import AdapterLogger

from dbt.adapters.databricks.global_state import GlobalState

logger = AdapterLogger("Databricks")
_suppress_connector_dbt_events: ContextVar[bool] = ContextVar(
    "suppress_connector_dbt_events", default=False
)
_gc_state = threading.local()


def _on_gc_event(phase: str, _info: dict[str, Any], _state: threading.local = _gc_state) -> None:
    # Cyclic GC can finalize a connector Connection before DatabricksHandle.__del__ runs.
    depth = getattr(_state, "depth", 0)
    if phase == "start":
        _state.depth = depth + 1
    elif phase == "stop" and depth > 0:
        _state.depth = depth - 1


def _allow_connector_dbt_events(
    _record: LogRecord,
    _suppress: ContextVar[bool] = _suppress_connector_dbt_events,
    _state: threading.local = _gc_state,
) -> bool:
    return not _suppress.get() and getattr(_state, "depth", 0) == 0


@contextmanager
def suppress_connector_dbt_events() -> Iterator[None]:
    token = _suppress_connector_dbt_events.set(True)
    try:
        yield
    finally:
        _suppress_connector_dbt_events.reset(token)


class DbtCoreHandler(Handler):
    def __init__(self, level: Union[str, int], dbt_logger: AdapterLogger):
        super().__init__(level=level)
        self.logger = dbt_logger

    def emit(self, record: LogRecord) -> None:
        # record.levelname will be debug, info, warning, error, or critical
        # these map 1-to-1 with methods of the AdapterLogger
        log_func = getattr(self.logger, record.levelname.lower())
        log_func(record.getMessage())


dbt_adapter_logger = AdapterLogger("databricks-sql-connector")

pysql_logger = getLogger("databricks.sql")
pysql_logger_level = GlobalState.get_connector_log_level()
pysql_logger.setLevel(pysql_logger_level)

pysql_handler = DbtCoreHandler(dbt_logger=dbt_adapter_logger, level=pysql_logger_level)
pysql_handler.addFilter(_allow_connector_dbt_events)
pysql_logger.addHandler(pysql_handler)

gc.callbacks.append(_on_gc_event)
