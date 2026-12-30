import itertools
import json
import re
import threading
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, cast

from dbt.adapters.contracts.connection import Credentials
from dbt_common.exceptions import DbtConfigError, DbtValidationError
from mashumaro import DataClassDictMixin
from requests import PreparedRequest
from requests.auth import AuthBase

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config, CredentialsProvider
from dbt.adapters.databricks.global_state import GlobalState
from dbt.adapters.databricks.logging import logger
from dbt.adapters.databricks.spog.capabilities import sdk_supports_workspace_id
from dbt.adapters.databricks.spog.extract import extract_workspace_id

CATALOG_KEY_IN_SESSION_PROPERTIES = "databricks.catalog"
DBT_DATABRICKS_INVOCATION_ENV_REGEX = re.compile("^[A-z0-9\\-]+$")
EXTRACT_CLUSTER_ID_FROM_HTTP_PATH_REGEX = re.compile(r"/?sql/protocolv1/o/\d+/([^?&]+)")
DBT_DATABRICKS_HTTP_SESSION_HEADERS = "DBT_DATABRICKS_HTTP_SESSION_HEADERS"

REDIRECT_URL = "http://localhost:8020"
CLIENT_ID = "dbt-databricks"
SCOPES = ["all-apis", "offline_access"]
MAX_NT_PASSWORD_SIZE = 1280

# When using an Azure App Registration with the SPA platform, the refresh token will
# also expire after 24h. Silently accept this in this case.
SPA_CLIENT_FIXED_TIME_LIMIT_ERROR = "AADSTS700084"
_CONFIG_INITIALIZATION_LOCK = threading.Lock()

# Mirrors Fusion's `dbt debug` redaction, but also splits on `.` because Spark confs such as
# `fs.s3a.secret.key` are dot-separated.
CREDENTIAL_KEY_SEGMENTS = frozenset(
    {
        "password",
        "token",
        "secret",
        "secrets",
        "passphrase",
        "key",
        "keyfile",
        "credential",
        "credentials",
    }
)
NON_CREDENTIAL_KEYS = frozenset({"token_uri", "access_key_id", "client_cert_key"})
CREDENTIAL_KEY_SEPARATOR_REGEX = re.compile(r"[_.]")


def _is_credential_key(key: Any) -> bool:
    if not isinstance(key, str):
        return False
    key = key.lower()
    return key not in NON_CREDENTIAL_KEYS and any(
        segment in CREDENTIAL_KEY_SEGMENTS for segment in CREDENTIAL_KEY_SEPARATOR_REGEX.split(key)
    )


def _redact_nested_credentials(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            k: _redact_nested_credentials(v) for k, v in value.items() if not _is_credential_key(k)
        }
    if isinstance(value, (list, tuple)):
        return [_redact_nested_credentials(item) for item in value]
    return value


class _DebugRedactedDict(dict[str, Any]):
    # `dbt debug` prints `str()` of connection values. dbt-core's partial-parse profile hash uses
    # their `pprint` form (`dict.__repr__`), which must keep every value so edits trigger a reparse.
    def __str__(self) -> str:
        return str(_redact_nested_credentials(self))


@dataclass
class DatabricksCredentials(Credentials):
    database: Optional[str] = None  # type: ignore[assignment]
    schema: Optional[str] = None  # type: ignore[assignment]
    host: Optional[str] = None
    http_path: Optional[str] = None
    token: Optional[str] = None
    client_id: Optional[str] = None
    client_secret: Optional[str] = None
    azure_client_id: Optional[str] = None
    azure_client_secret: Optional[str] = None
    oauth_redirect_url: Optional[str] = None
    oauth_scopes: Optional[list[str]] = None
    session_properties: Optional[dict[str, Any]] = None
    connection_parameters: Optional[dict[str, Any]] = None
    auth_type: Optional[str] = None

    # Path of the file holding the OIDC ID token, for `auth_type: file-oidc`.
    oidc_token_filepath: Optional[str] = None

    # Named compute resources specified in the profile. Used for
    # creating a connection when a model specifies a compute resource.
    compute: Optional[dict[str, Any]] = None

    # Query tags to be applied to all queries from this connection
    query_tags: Optional[str] = None

    connect_retries: int = 1
    connect_timeout: Optional[int] = None
    retry_all: bool = False
    connect_max_idle: Optional[int] = None
    reuse_sessions: bool = False
    _credentials_manager: Optional["DatabricksCredentialManager"] = None

    _ALIASES = {
        "catalog": "database",
        "target_catalog": "target_database",
    }

    @classmethod
    def __pre_deserialize__(cls, data: dict[Any, Any]) -> dict[Any, Any]:
        data = super().__pre_deserialize__(data)
        data.setdefault("database", None)
        data.setdefault("connection_parameters", {})
        data["connection_parameters"].setdefault("_retry_stop_after_attempts_count", 30)
        data["connection_parameters"].setdefault("_retry_delay_max", 60)
        return data

    def __post_init__(self) -> None:
        if "." in (self.schema or ""):
            raise DbtValidationError(
                f"The schema should not contain '.': {self.schema}\n"
                "If you are trying to set a catalog, please use `catalog` instead.\n"
            )

        session_properties = self.session_properties or {}
        if CATALOG_KEY_IN_SESSION_PROPERTIES in session_properties:
            if self.database is None:
                self.database = session_properties[CATALOG_KEY_IN_SESSION_PROPERTIES]
                del session_properties[CATALOG_KEY_IN_SESSION_PROPERTIES]
            else:
                raise DbtValidationError(
                    f"Got duplicate keys: (`{CATALOG_KEY_IN_SESSION_PROPERTIES}` "
                    'in session_properties) all map to "database"'
                )
        self.session_properties = session_properties

        if self.database is not None:
            database = self.database.strip()
            if not database:
                raise DbtValidationError(f"Invalid catalog name : `{self.database}`.")
            self.database = database
        else:
            self.database = "hive_metastore"

        connection_parameters = self.connection_parameters or {}
        for key in (
            "server_hostname",
            "http_path",
            "access_token",
            "client_id",
            "client_secret",
            "session_configuration",
            "catalog",
            "schema",
            "_user_agent_entry",
            "user_agent_entry",
        ):
            if key in connection_parameters:
                raise DbtValidationError(f"The connection parameter `{key}` is reserved.")
        if "http_headers" in connection_parameters:
            http_headers = connection_parameters["http_headers"]
            if not isinstance(http_headers, dict) or any(
                not isinstance(key, str) or not isinstance(value, str)
                for key, value in http_headers.items()
            ):
                raise DbtValidationError(
                    "The connection parameter `http_headers` should be dict of strings: "
                    f"{http_headers}."
                )
        if "_socket_timeout" not in connection_parameters:
            connection_parameters["_socket_timeout"] = 600
        self.connection_parameters = connection_parameters
        self._credentials_manager = DatabricksCredentialManager.create_from(self)

    def validate_creds(self) -> None:
        for key in ["host", "http_path"]:
            if not getattr(self, key):
                raise DbtConfigError(f"The config '{key}' is required to connect to Databricks")
        if not self.token and self.auth_type not in ("oauth", "env-oidc", "file-oidc"):
            raise DbtConfigError(
                "The config `auth_type` must be one of `oauth`, `env-oidc`, or `file-oidc` "
                "when not using an access token"
            )

        # Without an explicit client_id the SDK is handed the `dbt-databricks`
        # public client, which carries no federation policy, and fails with a 401.
        if not self.token and self.auth_type in ("env-oidc", "file-oidc") and not self.client_id:
            raise DbtConfigError(
                "The config 'client_id' is required to connect to Databricks "
                f"with 'auth_type: {self.auth_type}'"
            )

        if not self.client_id and self.client_secret:
            raise DbtConfigError(
                "The config 'client_id' is required to connect "
                "to Databricks when 'client_secret' is present"
            )

        if (not self.azure_client_id and self.azure_client_secret) or (
            self.azure_client_id and not self.azure_client_secret
        ):
            raise DbtConfigError(
                "The config 'azure_client_id' and 'azure_client_secret' "
                "must be both present or both absent"
            )

    @classmethod
    def get_invocation_env(cls) -> Optional[str]:
        invocation_env = GlobalState.get_invocation_env()
        if invocation_env:
            # Thrift doesn't allow nested () so we need to ensure
            # that the passed user agent is valid.
            if not DBT_DATABRICKS_INVOCATION_ENV_REGEX.search(invocation_env):
                raise DbtValidationError(f"Invalid invocation environment: {invocation_env}")
        return invocation_env

    @classmethod
    def get_all_http_headers(cls, user_http_session_headers: dict[str, str]) -> dict[str, str]:
        http_session_headers_str = GlobalState.get_http_session_headers()

        http_session_headers_dict: dict[str, str] = (
            {
                k: v if isinstance(v, str) else json.dumps(v)
                for k, v in json.loads(http_session_headers_str).items()
            }
            if http_session_headers_str is not None
            else {}
        )

        intersect_http_header_keys = (
            user_http_session_headers.keys() & http_session_headers_dict.keys()
        )

        if len(intersect_http_header_keys) > 0:
            raise DbtValidationError(
                f"Intersection with reserved http_headers in keys: {intersect_http_header_keys}"
            )

        http_session_headers_dict.update(user_http_session_headers)

        return http_session_headers_dict

    @property
    def type(self) -> str:
        return "databricks"

    @property
    def unique_field(self) -> str:
        return cast(str, self.host)

    def connection_info(self, *, with_aliases: bool = False) -> Iterable[tuple[str, Any]]:
        as_dict = self.to_dict(omit_none=False)
        connection_keys = set(self._connection_keys(with_aliases=with_aliases))
        aliases: list[str] = []
        if with_aliases:
            aliases = [k for k, v in self._ALIASES.items() if v in connection_keys]
        for key in itertools.chain(self._connection_keys(with_aliases=with_aliases), aliases):
            if key in as_dict:
                value = as_dict[key]
                # `with_aliases=True` builds the Jinja `target` context, which keeps raw values.
                if not with_aliases and isinstance(value, dict):
                    value = _DebugRedactedDict(value)
                yield key, value

    def _connection_keys(self, *, with_aliases: bool = False) -> tuple[str, ...]:
        # Assuming `DatabricksCredentials.connection_info(self, *, with_aliases: bool = False)`
        # is called from only:
        #
        # - `Profile` with `with_aliases=True`
        # - `DebugTask` without `with_aliases` (`False` by default)
        #
        # Thus, if `with_aliases` is `True`, `DatabricksCredentials._connection_keys` should return
        # the internal key names; otherwise it can use aliases to show in `dbt debug`.
        connection_keys = ["host", "http_path", "schema"]
        if with_aliases:
            connection_keys.insert(2, "database")
        elif self.database:
            connection_keys.insert(2, "catalog")
        if self.session_properties:
            connection_keys.append("session_properties")
        return tuple(connection_keys)

    @classmethod
    def extract_cluster_id(cls, http_path: str) -> Optional[str]:
        m = EXTRACT_CLUSTER_ID_FROM_HTTP_PATH_REGEX.match(http_path)
        if m:
            return m.group(1).strip()
        else:
            return None

    @property
    def cluster_id(self) -> Optional[str]:
        return self.extract_cluster_id(self.http_path)  # type: ignore[arg-type]

    def authenticate(self) -> "DatabricksCredentialManager":
        self.validate_creds()
        assert self._credentials_manager is not None, "Credentials manager is not set."
        return self._credentials_manager


class BearerAuth(AuthBase):
    """This mix-in is passed to our requests Session to explicitly
    use the bearer authentication method.

    Without this, a local .netrc file in the user's home directory
    will override the auth headers provided by our header_factory.

    More details in issue #337.
    """

    def __init__(self, header_factory: CredentialsProvider):
        self.header_factory = header_factory

    def __call__(self, r: PreparedRequest) -> PreparedRequest:
        r.headers.update(**self.header_factory())
        return r


PySQLCredentialProvider = Callable[[], Callable[[], dict[str, str]]]


@dataclass
class DatabricksCredentialManager(DataClassDictMixin):
    host: str
    client_id: str
    client_secret: str
    azure_client_id: Optional[str] = None
    azure_client_secret: Optional[str] = None
    oauth_redirect_url: str = REDIRECT_URL
    oauth_scopes: list[str] = field(default_factory=lambda: SCOPES)
    token: Optional[str] = None
    auth_type: Optional[str] = None
    oidc_token_filepath: Optional[str] = None
    workspace_id: Optional[str] = None

    @classmethod
    def create_from(cls, credentials: DatabricksCredentials) -> "DatabricksCredentialManager":
        return DatabricksCredentialManager(
            host=credentials.host or "",
            token=credentials.token,
            client_id=credentials.client_id or CLIENT_ID,
            client_secret=credentials.client_secret or "",
            azure_client_id=credentials.azure_client_id,
            azure_client_secret=credentials.azure_client_secret,
            oauth_redirect_url=credentials.oauth_redirect_url or REDIRECT_URL,
            oauth_scopes=credentials.oauth_scopes or SCOPES,
            auth_type=credentials.auth_type,
            oidc_token_filepath=credentials.oidc_token_filepath,
            workspace_id=extract_workspace_id(credentials.http_path),
        )

    def _config_kwargs(self, **base: Any) -> dict[str, Any]:
        """Conditionally add workspace_id to Config kwargs when the SDK supports it.

        SPOG (account-level vanity hosts) needs `workspace_id` plumbed into the
        SDK Config so REST calls carry the X-Databricks-Org-Id header. We only
        add it when (a) one was extracted from http_path's `?o=` and (b) the
        installed SDK exposes the field.
        """
        if self.workspace_id and sdk_supports_workspace_id():
            base["workspace_id"] = self.workspace_id
        return base

    def authenticate_with_pat(self) -> Config:
        return Config(**self._config_kwargs(host=self.host, token=self.token))

    def authenticate_with_oauth_m2m(self) -> Config:
        return Config(
            **self._config_kwargs(
                host=self.host,
                client_id=self.client_id,
                client_secret=self.client_secret,
                auth_type="oauth-m2m",
            )
        )

    def authenticate_with_oidc(self) -> Config:
        kwargs = self._config_kwargs(
            host=self.host,
            client_id=self.client_id,
            auth_type=self.auth_type,
        )
        if self.oidc_token_filepath:
            kwargs["oidc_token_filepath"] = self.oidc_token_filepath
        return Config(**kwargs)

    def authenticate_with_external_browser(self) -> Config:
        return Config(
            **self._config_kwargs(
                host=self.host,
                client_id=self.client_id,
                client_secret=self.client_secret,
                auth_type="external-browser",
            )
        )

    def legacy_authenticate_with_azure_client_secret(self) -> Config:
        return Config(
            **self._config_kwargs(
                host=self.host,
                azure_client_id=self.client_id,
                azure_client_secret=self.client_secret,
                auth_type="azure-client-secret",
            )
        )

    def authenticate_with_azure_client_secret(self) -> Config:
        return Config(
            **self._config_kwargs(
                host=self.host,
                azure_client_id=self.azure_client_id,
                azure_client_secret=self.azure_client_secret,
                auth_type="azure-client-secret",
            )
        )

    def __post_init__(self) -> None:
        # Defer Config construction to first use so dbt parse/list/compile
        # stay offline.
        if not hasattr(self, "_config"):
            self._config: Optional[Config] = None

    def _ensure_config(self) -> Config:
        """Build (or return cached) SDK Config. Triggers authentication."""
        # Fast path: avoid locking after initialization
        if self._config is not None:
            return self._config

        with _CONFIG_INITIALIZATION_LOCK:
            # Recheck after waiting: another thread may have initialized it,
            # avoiding a duplicate Config
            if self._config is not None:
                return self._config

            if self.token:
                self._config = self.authenticate_with_pat()
            elif self.auth_type in ("env-oidc", "file-oidc"):
                self._config = self.authenticate_with_oidc()
            elif self.azure_client_id and self.azure_client_secret:
                self._config = self.authenticate_with_azure_client_secret()
            elif not self.client_secret:
                self._config = self.authenticate_with_external_browser()
            else:
                auth_methods = {
                    "oauth-m2m": self.authenticate_with_oauth_m2m,
                    "legacy-azure-client-secret": self.legacy_authenticate_with_azure_client_secret,
                }

                # If the secret starts with dose, high chance is it is a databricks secret
                if self.client_secret.startswith("dose"):
                    auth_sequence = ["oauth-m2m", "legacy-azure-client-secret"]
                else:
                    auth_sequence = ["legacy-azure-client-secret", "oauth-m2m"]

                exceptions = []
                for i, auth_type in enumerate(auth_sequence):
                    try:
                        # The Config constructor will implicitly init auth and throw if failed
                        self._config = auth_methods[auth_type]()
                        if auth_type == "legacy-azure-client-secret":
                            logger.warning(
                                "You are using Azure Service Principal, "
                                "please use 'azure_client_id' and 'azure_client_secret' instead."
                            )
                        break  # Exit loop if authentication is successful
                    except Exception as e:
                        exceptions.append((auth_type, e))
                        next_auth_type = (
                            auth_sequence[i + 1] if i + 1 < len(auth_sequence) else None
                        )
                        if next_auth_type:
                            logger.warning(
                                f"Failed to authenticate with {auth_type}, "
                                f"trying {next_auth_type} next. Error: {e}"
                            )
                        else:
                            logger.error(
                                f"Failed to authenticate with {auth_type}. "
                                f"No more authentication methods to try. Error: {e}"
                            )
                            raise Exception(
                                f"All authentication methods failed. Details: {exceptions}"
                            )

            # Narrow Optional[Config] for the return type.
            assert self._config is not None
            return self._config

    @property
    def api_client(self) -> WorkspaceClient:
        return WorkspaceClient(config=self._ensure_config())

    @property
    def credentials_provider(self) -> PySQLCredentialProvider:
        def inner() -> Callable[[], dict[str, str]]:
            return self.header_factory

        return inner

    @property
    def header_factory(self) -> CredentialsProvider:
        header_factory = self._ensure_config()._header_factory
        assert header_factory is not None, "Header factory is not set."
        return header_factory

    @property
    def config(self) -> Config:
        return self._ensure_config()
