import io
import os
from typing import Optional
from urllib.parse import urlparse

from minio import Minio
from minio.error import S3Error

from .config import settings
from .logging_setup import logger


class HybridAssetStorage:
    """Stores PixelRAG raw assets and cropped patches in Silo S3 when provisioned, else local persistent volume."""

    def __init__(self) -> None:
        self._client: Optional[Minio] = None
        self.s3_enabled = bool(settings.serving_s3_access_key and settings.serving_s3_secret_key)
        if self.s3_enabled:
            parsed = urlparse(settings.s3_endpoint)
            endpoint = parsed.netloc or settings.s3_endpoint.replace("http://", "").replace("https://", "")
            self._client = Minio(
                endpoint,
                access_key=settings.serving_s3_access_key,
                secret_key=settings.serving_s3_secret_key,
                secure=parsed.scheme == "https",
            )

    def ensure_buckets(self) -> None:
        os.makedirs(settings.local_asset_dir, exist_ok=True)
        for bucket in (settings.serving_s3_raw_bucket, settings.serving_s3_patch_bucket):
            os.makedirs(os.path.join(settings.local_asset_dir, bucket), exist_ok=True)
            if self._client is not None:
                try:
                    if not self._client.bucket_exists(bucket):
                        self._client.make_bucket(bucket)
                        logger.info("s3_bucket_created", bucket=bucket)
                except Exception as exc:
                    logger.warning("s3_bucket_check_failed", bucket=bucket, error=str(exc))

    def _local_path(self, bucket: str, object_name: str) -> str:
        safe_rel = os.path.normpath(object_name).lstrip("/\\")
        base = os.path.abspath(os.path.join(settings.local_asset_dir, bucket))
        full = os.path.abspath(os.path.join(base, safe_rel))
        if not full.startswith(base + os.sep) and full != base:
            raise ValueError("Invalid object path")
        return full

    def put_bytes(self, bucket: str, object_name: str, data: bytes, content_type: str) -> str:
        if self._client is not None:
            try:
                self._client.put_object(
                    bucket_name=bucket,
                    object_name=object_name,
                    data=io.BytesIO(data),
                    length=len(data),
                    content_type=content_type,
                )
                return f"s3://{bucket}/{object_name}"
            except Exception as exc:
                logger.warning("s3_put_fallback_local", bucket=bucket, object_name=object_name, error=str(exc))

        path = self._local_path(bucket, object_name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
        return f"file://{bucket}/{object_name}"

    def get_bytes(self, bucket: str, object_name: str) -> Optional[bytes]:
        if self._client is not None:
            try:
                resp = self._client.get_object(bucket, object_name)
                try:
                    return resp.read()
                finally:
                    resp.close()
                    resp.release_conn()
            except S3Error:
                pass
            except Exception as exc:
                logger.warning("s3_get_failed", bucket=bucket, object_name=object_name, error=str(exc))

        path = self._local_path(bucket, object_name)
        if os.path.isfile(path):
            with open(path, "rb") as f:
                return f.read()
        return None

    def delete_object(self, bucket: str, object_name: str) -> None:
        if self._client is not None:
            try:
                self._client.remove_object(bucket, object_name)
            except S3Error as exc:
                logger.warning("s3_delete_failed", bucket=bucket, object_name=object_name, error=str(exc))
        path = self._local_path(bucket, object_name)
        if os.path.isfile(path):
            try:
                os.remove(path)
            except OSError:
                pass

    def health_check(self) -> bool:
        if self._client is not None:
            try:
                self._client.list_buckets()
                return True
            except Exception:
                return False
        return os.path.isdir(settings.local_asset_dir)


object_storage = HybridAssetStorage()

