import json

import requests
import requests.adapters
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage

from cloud_optimized_dicom.utils import upload_and_count_file


class _RateLimitedOnceAdapter(requests.adapters.BaseAdapter):
    """Answers the first upload with a 429 and every other request with success."""

    def __init__(self):
        super().__init__()
        self.upload_attempts = 0

    def send(self, request, **kwargs):
        response = requests.Response()
        response.request = request
        response.url = request.url
        if "/upload/" in request.url:
            self.upload_attempts += 1
        if "/upload/" in request.url and self.upload_attempts == 1:
            response.status_code = 429
            response._content = b'{"error": {"code": 429}}'
        else:
            response.status_code = 200
            response._content = json.dumps(
                {
                    "bucket": "bucket",
                    "name": "thumbnail.jpg",
                    "storageClass": "STANDARD",
                }
            ).encode()
        response.headers["content-type"] = "application/json"
        return response

    def close(self):
        pass


def test_upload_retries_after_rate_limit(tmp_path):
    """google-cloud-storage 2.x retries an upload only when asked, so this
    fails against 2.x if the retry is dropped; 3.x retries by default."""
    adapter = _RateLimitedOnceAdapter()
    session = requests.Session()
    session.mount("https://", adapter)
    # The storage client reads this off its transport to pick an endpoint.
    session.is_mtls = False
    client = storage.Client(
        project="project", credentials=AnonymousCredentials(), _http=session
    )
    local_path = tmp_path / "thumbnail.jpg"
    local_path.write_bytes(b"jpeg bytes")
    blob = storage.Blob.from_string("gs://bucket/thumbnail.jpg", client=client)

    upload_and_count_file(blob, str(local_path))

    assert adapter.upload_attempts == 2
    assert blob.storage_class == "STANDARD"
