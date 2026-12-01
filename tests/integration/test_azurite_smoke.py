"""Smoke test for the Azurite fixtures. The storage spike (SQ-1 to SQ-6) is separate."""

from urllib.parse import urlsplit

import pytest
from azure.storage.blob import BlobServiceClient

pytestmark = pytest.mark.integration


def test_blob_round_trip(azurite_client: BlobServiceClient, azurite_root: str) -> None:
    root = urlsplit(azurite_root)
    blob = azurite_client.get_blob_client(
        container=root.netloc, blob=f"{root.path.lstrip('/')}/smoke.bin"
    )
    payload = b"gridcarbon\x00smoke\xff"

    blob.upload_blob(payload)
    assert blob.download_blob().readall() == payload

    blob.delete_blob()
    assert not blob.exists()
