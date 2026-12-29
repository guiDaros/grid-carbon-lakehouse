"""Create the Azurite blob container of the local lake, if it is not there (specs/006, D-37).

Run in the Airflow container by gridcarbon's Python before Airflow starts: delta-rs writes into a
container but does not create one.
"""

import contextlib

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient

from gridcarbon.config import load_settings
from gridcarbon.storage import azure_blob


def main() -> None:
    settings = load_settings()
    connection_string, container, _ = azure_blob(settings.require_storage_uri(), settings)
    with (
        BlobServiceClient.from_connection_string(connection_string.get_secret_value()) as client,
        contextlib.suppress(ResourceExistsError),
    ):
        client.create_container(container)


if __name__ == "__main__":
    main()
