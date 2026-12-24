"""The dbt-duckdb plugin that gives dbt's connection access to the lake (spec 005, D-10).

`dbt/profiles.yml` names this module; dbt-duckdb imports it and calls `configure_connection`
on the connection it opens. The setup is `storage.configure_duckdb`, so a credential is read
from the environment and appears in no dbt file, log or target (NFR-3).
"""

from typing import Any  # dbt-duckdb hands the profile's plugin config as an untyped dict

import duckdb
from dbt.adapters.duckdb.plugins import BasePlugin

from gridcarbon.config import load_settings
from gridcarbon.storage import configure_duckdb


class Plugin(BasePlugin):
    def initialize(self, plugin_config: dict[str, Any]) -> None:  # see the import of Any
        self._root = str(plugin_config["root"])

    def configure_connection(self, conn: duckdb.DuckDBPyConnection) -> None:
        configure_duckdb(conn, self._root, load_settings())
