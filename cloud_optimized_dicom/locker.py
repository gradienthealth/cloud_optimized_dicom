# Handy way of keeping pylance happy without circular imports
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from google.api_core.exceptions import NotFound, PreconditionFailed

from cloud_optimized_dicom.config import logger
from cloud_optimized_dicom.errors import LockAcquisitionError, LockVerificationError
from cloud_optimized_dicom.series_metadata import SeriesMetadata

if TYPE_CHECKING:
    from cloud_optimized_dicom.cod_object import CODObject

LOCK_FILE_NAME = ".gradient.lock"


class CODLocker:
    """Class for managing the lock file for a COD object.

    Args:
        cod_object (CODObject): The COD object to lock.
    """

    def __init__(self, cod_object: "CODObject"):
        self.cod_object = cod_object

    def acquire(
        self, create_if_missing: bool = True, empty_lock_override_age: float = None
    ):
        """Create the lock file, holding the series metadata as read from the datastore.

        Args:
            create_if_missing (bool): If False, the series must already exist.
            empty_lock_override_age (float): Minimum age (in hours) at which an existing lock that
                lists no instances is replaced. None or 0 never replaces a lock.

        Raises:
            LockAcquisitionError: if a lock exists and cannot be replaced, or another writer locks the series first.
            CODObjectNotFoundError: if the series does not exist and `create_if_missing` is False.
        """
        blob_store = self.cod_object.blob_store
        lock_uri = self.lock_uri
        if (existing_lock := blob_store.stat(lock_uri)) is not None:
            if not empty_lock_override_age:
                raise LockAcquisitionError(
                    f"COD:LOCK:ACQUISITION_FAILED:DIFF_GEN_LOCK_ALREADY_EXISTS:{lock_uri} (generation: {existing_lock.generation})"
                )
            if datetime.now(timezone.utc) - existing_lock.updated < timedelta(
                hours=empty_lock_override_age
            ):
                raise LockAcquisitionError(
                    f"COD:LOCK:ACQUISITION_FAILED:LOCK_TOO_RECENT_TO_OVERRIDE:{lock_uri} (updated: {existing_lock.updated})"
                )
            try:
                lock_data = SeriesMetadata.from_bytes(blob_store.read_bytes(lock_uri))
                if len(lock_data.instances) > 0:
                    raise LockAcquisitionError(
                        f"COD:LOCK:ACQUISITION_FAILED:CANNOT_OVERRIDE_NON_EMPTY_LOCK:{lock_uri} (instances: {len(lock_data.instances)})"
                    )
                blob_store.delete(
                    lock_uri, if_generation_match=existing_lock.generation
                )
            except (NotFound, PreconditionFailed) as e:
                raise LockAcquisitionError(
                    f"COD:LOCK:ACQUISITION_FAILED:STALE_LOCK_CHANGED_DURING_OVERRIDE:{lock_uri} (generation: {existing_lock.generation})"
                ) from e
            logger.warning(f"COD:LOCK:OVERRIDING_STALE_LOCK:{lock_uri}")

        self.cod_object.get_metadata(create_if_missing=create_if_missing)

        try:
            written = blob_store.upload_bytes(
                lock_uri,
                self.cod_object._metadata.to_gzipped_json(),
                content_type="application/json",
                content_encoding="gzip",
                if_generation_match=0,
            )
        except PreconditionFailed:
            raise LockAcquisitionError(
                "COD:LOCK:ACQUISITION_FAILED:STOLEN_DURING_METADATA_FETCH"
            )

        self.cod_object.lock_generation = written.generation
        logger.info(
            f"COD:LOCK:ACQUIRED:{lock_uri} (generation: {self.cod_object.lock_generation})"
        )

    def verify(self):
        """Verify that the lock file still exists and has the same generation.

        Raises:
            LockVerificationError: if it does not.
        """
        if (lock := self.cod_object.blob_store.stat(self.lock_uri)) is None:
            msg = "COD:LOCK:MISSING_ON_VERIFY"
            logger.critical(msg)
            raise LockVerificationError(msg)
        if lock.generation != self.cod_object.lock_generation:
            msg = f"COD:LOCK:GEN_MISMATCH_ON_VERIFY:FOUND:{lock.generation} != EXPECTED:{self.cod_object.lock_generation}"
            logger.critical(msg)
            raise LockVerificationError(msg)

    def release(self):
        """Release the lock by deleting the lock file.

        Raises:
            LockVerificationError: if the lock file is missing or has a different generation.
            PreconditionFailed: if the lock file is replaced after that check.
            NotFound: if the lock file is deleted after that check.
        """
        try:
            self.verify()
        except LockVerificationError as e:
            logger.critical(f"COD:LOCK:RELEASE:VERIFICATION_ERROR:{e}")
            raise e
        # another writer may have replaced the lock since verify()
        self.cod_object.blob_store.delete(
            self.lock_uri, if_generation_match=self.cod_object.lock_generation
        )
        self.cod_object.lock_generation = None
        logger.info(f"COD:LOCK:RELEASE:SUCCESS:{self.lock_uri}")

    @property
    def lock_uri(self) -> str:
        return f"{self.cod_object.datastore_series_uri}/{LOCK_FILE_NAME}"
