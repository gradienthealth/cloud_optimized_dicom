import json
import os

import requests
import requests.adapters
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage

from cloud_optimized_dicom.cod_object import CODObject

STUDY_UID = "1.2.826.0.1.3680043.8.498.1"
SERIES_UID = "1.2.826.0.1.3680043.8.498.2"


class _RateLimitedOnceAdapter(requests.adapters.BaseAdapter):
    """Answers the first upload with a 429, other uploads with success, and
    every read with a 404."""

    def __init__(self):
        super().__init__()
        self.upload_attempts = 0

    def send(self, request, **kwargs):
        response = requests.Response()
        response.request = request
        response.url = request.url
        response.headers["content-type"] = "application/json"
        if "/upload/" not in request.url:
            response.status_code = 404
            response._content = b'{"error": {"code": 404}}'
            return response
        self.upload_attempts += 1
        if self.upload_attempts == 1:
            response.status_code = 429
            response._content = b'{"error": {"code": 429}}'
        else:
            response.status_code = 200
            response._content = json.dumps(
                {
                    "bucket": "bucket",
                    "name": "object",
                    "storageClass": "STANDARD",
                }
            ).encode()
        return response

    def close(self):
        pass


# google-cloud-storage 2.x retries an upload only when asked, so these fail
# against 2.x if a retry is dropped; 3.x retries every upload by default.


def test_thumbnail_sync_retries_after_rate_limit():
    adapter = _RateLimitedOnceAdapter()
    cod_obj = _cod_object_behind(adapter)
    cod_obj._metadata.metadata_fields["thumbnail"] = {
        "uri": "gs://bucket/dicomweb/thumbnail.jpg"
    }
    with open(os.path.join(cod_obj.get_temp_dir(), "thumbnail.jpg"), "wb") as f:
        f.write(b"jpeg bytes")
    cod_obj._thumbnail_synced = False

    cod_obj._sync_thumbnail()

    assert adapter.upload_attempts == 2
    assert cod_obj._thumbnail_synced


def test_error_log_upload_retries_after_rate_limit():
    adapter = _RateLimitedOnceAdapter()
    cod_obj = _cod_object_behind(adapter)

    cod_obj.upload_error_log("series failed")

    assert adapter.upload_attempts == 2


def _cod_object_behind(adapter: requests.adapters.BaseAdapter) -> CODObject:
    """Returns a write-mode CODObject whose storage requests go to `adapter`."""
    session = requests.Session()
    session.mount("https://", adapter)
    # The storage client reads this off its transport to pick an endpoint.
    session.is_mtls = False
    client = storage.Client(
        project="project", credentials=AnonymousCredentials(), _http=session
    )
    return CODObject(
        datastore_path="gs://bucket/dicomweb",
        client=client,
        study_uid=STUDY_UID,
        series_uid=SERIES_UID,
        mode="w",
        sync_on_exit=False,
    )
