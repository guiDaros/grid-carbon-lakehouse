"""Spike 005: a dbt-duckdb plugin that gives dbt's connection access to the lake.

dbt-duckdb imports this by module name (`module_paths` in the profile) and calls
`configure_connection` once, on the connection it just opened. It reuses
`storage.configure_duckdb`, so the Azurite key is read from the environment and appears in
no dbt file. The production version of this plugin belongs to spec 005, T2.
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
