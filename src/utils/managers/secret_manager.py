from google.cloud import secretmanager
import json
import time
from src.utils.logger import logger
from threading import Lock
from typing import Dict, Tuple, Union
import time

# Thread-safe cache implementation
_secret_cache: Dict[str, Tuple[str, float]] = {}
_cache_lock = Lock()
_CACHE_EXPIRATION_SECONDS = 3600  # 1 hour cache expiration

def _get_cached_secret(secret_id: str) -> Union[str, None]:
    """
    Retrieve a secret from cache if it exists and hasn't expired.
    Returns None if secret is not in cache or has expired.
    """
    with _cache_lock:
        if secret_id not in _secret_cache:
            return None
        
        secret_value, expiration_time = _secret_cache[secret_id]
        if time.time() > expiration_time:
            del _secret_cache[secret_id]
            return None
            
        return secret_value

def _cache_secret(secret_id: str, secret_value: str) -> None:
    """
    Store a secret in cache with expiration time.
    """
    with _cache_lock:
        expiration_time = time.time() + _CACHE_EXPIRATION_SECONDS
        _secret_cache[secret_id] = (secret_value, expiration_time)

def _read_secret_payload(secret_id: str, version_id: str) -> bytes:
    client = secretmanager.SecretManagerServiceClient()
    secret_path = f"projects/agm-datalake/secrets/{secret_id}/versions/{version_id}"
    response = client.access_secret_version(request={"name": secret_path})
    return response.payload.data

def get_latest_secret_text(secret_id: str) -> str:
    """Read a rotating text secret without caching an old version."""
    return _read_secret_payload(secret_id, 'latest').decode('utf-8')

def get_secret(secret_id: str):
    try:
        # Check cache first
        cached_secret = _get_cached_secret(secret_id)
        if cached_secret is not None:
            return cached_secret

        payload = _read_secret_payload(secret_id, '1')
        
        try:
            json_string = payload.decode("UTF-8")
            secrets = json.loads(json_string)
        except Exception as e:
            try:
                json_string = payload.decode("ascii")
                secrets = json_string
            except Exception as e:
                logger.error(f"All decoding attempts failed: {e}")
                raise Exception(f"Error fetching secret: {e}")

        # Cache the successfully retrieved secret
        _cache_secret(secret_id, secrets)
        
        return secrets
        
    except Exception as e:
        logger.error(f"Unexpected error while fetching secret: {e}")
        raise
