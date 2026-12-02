"""Bounded dependency recovery evidence, without provider payloads or identifiers."""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import random
import time
import httplib2
import requests
from googleapiclient.errors import HttpError

from src.utils.exception import ServiceError
from src.utils.logger import logger

_recoveries = ContextVar('dependency_recoveries', default=None)


@contextmanager
def capture_recoveries():
    records = []
    token = _recoveries.set(records)
    try:
        yield records
    finally:
        _recoveries.reset(token)


def record_recovery(provider, operation, reason, attempts):
    record = dict(provider=provider, operation=operation, reason=reason, attempts=attempts)
    logger.warning('DEPENDENCY_RECOVERED ' + json.dumps(record, sort_keys=True))
    records = _recoveries.get()
    if records is not None:
        records.append(record)


def exception_chain(error):
    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        yield error
        error = error.__cause__ or error.__context__


def transient_ibkr_read(error):
    for cause in exception_chain(error):
        # A nested exhausted read already spent its budget. A failure in an
        # authentication/session/write operation must not be replayed by an
        # enclosing read's retry loop either.
        if isinstance(cause, IBKRReadFailure) or getattr(cause, '_ibkr_replay_unsafe', False):
            return None
        # TLS/certificate failures need inspection, not automatic replay.
        if isinstance(cause, requests.exceptions.SSLError):
            return None
        if isinstance(cause, requests.exceptions.Timeout):
            return 'timeout'
        if isinstance(cause, requests.exceptions.ConnectionError):
            return 'connection_error'
    details = getattr(error, 'details', {})
    if (details.get('ibkr_status') == 401
            and details.get('ibkr_message', '').strip().lower() == 'the access token expired'):
        return 'access_token_expired'
    return None


class IBKRReadFailure(ServiceError):
    """An exhausted safe read; distinct from validation and trading-session errors."""


class DrivePublicationFailure(ServiceError):
    """A final verified-publication failure, never a recovered quota rejection."""


def _drive_quota_reason(error):
    if not isinstance(error, HttpError):
        return None
    status = int(error.resp.status)
    if status == 429:
        return 'rateLimitExceeded'
    if status != 403:
        return None
    try:
        body = json.loads(error.content)
        reasons = {item.get('reason') for item in body.get('error', {}).get('errors', [])}
    except (TypeError, ValueError, AttributeError):
        return None
    return next((reason for reason in ('userRateLimitExceeded', 'rateLimitExceeded')
                 if reason in reasons), None)


def execute_drive_publication(request_factory, readback, verify, *, operation, max_attempts=5):
    """Retry explicit quota rejections only; uncertain writes require readback.

    A fresh request/session is built after a quota rejection. A transport failure
    is never replayed: only an independently verified destination can make it a
    success. The caller retains the stable identity and its verified stage.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            result = request_factory().execute()
        except HttpError as error:
            reason = _drive_quota_reason(error)
            if reason is None:
                raise
            if attempt == max_attempts:
                raise DrivePublicationFailure(
                    'Google Drive publication quota remained exhausted after bounded retries.',
                    503, code='google_drive_rate_limit',
                    details={'dependency': 'google_drive', 'operation': operation,
                             'attempts': attempt, 'upstream_status': int(error.resp.status),
                             'upstream_reason': reason},
                ) from None
            logger.warning(f'DRIVE_PUBLICATION_RETRY operation={operation} reason={reason} '
                           f'attempt={attempt} limit={max_attempts}')
            time.sleep(2 ** (attempt - 1) + random.random())
        except (OSError, httplib2.HttpLib2Error, requests.exceptions.RequestException):
            try:
                result = readback()
                verify(result)
            except Exception:
                raise DrivePublicationFailure(
                    'Google Drive publication outcome is uncertain; inspect the destination before retrying.',
                    503, code='google_drive_publication_uncertain',
                    details={'dependency': 'google_drive', 'operation': operation, 'attempts': attempt},
                ) from None
            record_recovery('google_drive', operation, 'confirmed_by_readback', attempt)
            return result
        else:
            verify(result)
            if attempt > 1:
                record_recovery('google_drive', operation, 'quota', attempt)
            return result
