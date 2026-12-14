import jwt
import time
import requests
import json
from datetime import date
from pathlib import Path
from src.utils.managers.secret_manager import get_secret
from src.utils.exception import handle_exception, ServiceError
from src.utils.logger import logger
from src.utils.ibkr_errors import raise_ibkr_response_error
from src.utils.error_diagnostics import safe_alias_response, safe_diagnostic_text, safe_upstream_details
from src.utils.ibkr_statements import statement_document
from functools import wraps
from threading import RLock
from urllib.parse import quote
import hashlib
import inspect
from contextlib import nullcontext
from src.utils.dependency_recovery import IBKRReadFailure, record_recovery, transient_ibkr_read

logger.announcement('Initializing Interactive Brokers Web API Service', type='info')
logger.announcement('Initialized Interactive Brokers Web API Service', type='success')

DAILY_AGREEMENT_FORM_NUMBERS = json.loads(
    (Path(__file__).resolve().parents[2] / 'lib' / 'ibkr_daily_agreements.json').read_text()
)
# Conservative application ceiling on the final JWT, below IBKR's documented
# 20 MB request maximum. The observed combined batch was rejected with 413.
DAILY_AGREEMENT_MAX_SIGNED_BYTES = 4_000_000


def _agreement_body(documents):
    return {'processDocuments': {'documents': documents, 'inputLanguage': 'en', 'translation': False}}


def _agreement_signed_bound(documents):
    # The PDF is already base64; JWT adds a second base64url layer. Reserve
    # 4 KiB for issuer/time claims, header and RSA signature. Check actual
    # signed bytes as well, before sending the first batch.
    size = len(json.dumps(_agreement_body(documents)).encode('ascii'))
    return 4 * ((size + 2) // 3) + 4096


def _agreement_failure_details(metadata, batches, outcomes):
    sent = {doc['formNumber'] for batch in batches[:metadata['batch']] for doc in batch}
    return {'agreement_batch': metadata['batch'], 'agreement_batches': len(batches),
            'agreement_signed_bytes': metadata['signedBytes'],
            'agreement_accepted_forms': [number for number, row in outcomes.items() if _is_accepted_status(row.get('status'))],
            'agreement_failed_batch_forms': metadata['formNumbers'],
            'agreement_unsubmitted_forms': [doc['formNumber'] for batch in batches for doc in batch if doc['formNumber'] not in sent]}


def _agreement_batches(documents):
    batches = []
    current = []
    for document in documents:
        if _agreement_signed_bound([document]) > DAILY_AGREEMENT_MAX_SIGNED_BYTES:
            raise ServiceError('One agreement exceeds the safe signed-request size; no batch submitted',
                               422, code='ibkr_agreement_too_large')
        if current and _agreement_signed_bound(current + [document]) > DAILY_AGREEMENT_MAX_SIGNED_BYTES:
            batches.append(current)
            current = []
        current.append(document)
    if current:
        batches.append(current)
    return batches

def credential_locked(func):
    """Serialize mutable credential context through the complete connector call.

    Do not increase request concurrency until immutable clients replace this boundary.
    No operation is retried by this decorator.
    """
    signature = inspect.signature(func)
    @wraps(func)
    def wrapped(self, *args, **kwargs):
        bound = signature.bind(self, *args, **kwargs)
        master = bound.arguments.get('master_account')
        if master and str(master).strip().upper() not in self.MASTER_ACCOUNT_CREDENTIALS:
            raise ServiceError('Unsupported IBKR master account', 400, code='ibkr_master_unsupported')
        with self._credential_lock:
            return func(self, *args, **kwargs)
    return wrapped


def retry_on_connection_error(max_retries=3, delay=1, *, read_only=False):
    """Recover allowlisted reads through wrapped transport errors before reporting.

    Safe reads have at most three attempts and one recognized expired-token
    refresh. Other methods retain their existing connection-message policy;
    this does not authorize new retries of broker mutations.
    """
    def decorator(func):
        @handle_exception
        @wraps(func)
        def wrapper(self, *args, **kwargs):
            # Own the final exception boundary outside all attempts. Inner
            # component handlers must not report a failure that later recovers.
            lock = getattr(self, '_credential_lock', None) if read_only else None
            with lock if lock is not None else nullcontext():
                return attempt_read(self, *args, **kwargs)

        def attempt_read(self, *args, **kwargs):
            last_exception = None
            refreshed_expired_token = False
            for attempt in range(max_retries):
                try:
                    result = func(self, *args, **kwargs)
                    if read_only and attempt:
                        record_recovery('ibkr', func.__name__, recovery_reason, attempt + 1)
                    return result
                except Exception as e:
                    last_exception = e
                    if read_only:
                        recovery_reason = transient_ibkr_read(e)
                        if recovery_reason is None:
                            raise
                        if (attempt == max_retries - 1
                                or recovery_reason == 'access_token_expired' and refreshed_expired_token):
                            raise IBKRReadFailure(
                                f'IBKR read failed after {attempt + 1} attempts ({recovery_reason}).',
                                502, code='ibkr_read_' + recovery_reason,
                                details={**safe_upstream_details(getattr(e, 'details', {})),
                                         'ibkr_operation': func.__name__, 'ibkr_attempts': attempt + 1,
                                         'ibkr_failure_reason': recovery_reason},
                            ).with_traceback(e.__traceback__) from None
                        if recovery_reason == 'access_token_expired':
                            self._invalidate_token()
                            refreshed_expired_token = True
                        logger.warning(f'IBKR_READ_RETRY operation={func.__name__} '
                                       f'reason={recovery_reason} attempt={attempt + 1} limit={max_retries}')
                        time.sleep(delay * (2 ** attempt))
                        continue
                    error_msg = str(e).lower()
                    if any(err in error_msg for err in [
                        'broken pipe', 'connection reset', 'connection aborted',
                        'connection timeout', 'socket.error', 'httplib.badstatusline',
                        'ssl.sslerror', 'connectionerror', 'timeout'
                    ]):
                        logger.warning(
                            f"Connection error on attempt {attempt + 1}/{max_retries}: {e}"
                        )
                        if attempt < max_retries - 1:
                            # Force token refresh and wait before retry (exponential back-off)
                            self._invalidate_token()
                            time.sleep(delay * (attempt + 1))
                            continue
                    # Not a retriable error or retries exhausted – re-raise
                    e._ibkr_replay_unsafe = True
                    raise
            # All retries exhausted – raise the last captured exception
            raise last_exception
        return wrapper
    return decorator

def _ibkr_timestamp():
    return time.strftime("%Y%m%d%H%M%S")

def _normalize_form_number(form_number):
    return str(form_number) if form_number is not None else None

def _is_accepted_status(status):
    normalized = str(status or "").strip().lower()
    return normalized in ("accepted", "submitted", "processed", "success")

def _is_rejected_status(status):
    normalized = str(status or "").strip().lower()
    return normalized not in ("", "accepted", "submitted", "processed", "success")


def _normalize_trading_permission_countries(trading_permissions: list) -> list:
    """Normalize IBKR's wildcard country enum without changing other values."""
    normalized_permissions = []
    for permission in trading_permissions:
        normalized_permission = {**permission}
        country = permission.get("country")
        if country is not None and str(country).strip().upper() == "ALL":
            normalized_permission["country"] = "All"
        normalized_permissions.append(normalized_permission)
    return normalized_permissions

class IBKRWebAPI:

    DEFAULT_MASTER_ACCOUNT = "I6413690"
    MASTER_ACCOUNT_CREDENTIALS = {
        "F10740574": {"client_id": "AGMTechnology-FA2", "key_id": "prodfa"},
        "I6413690": {"client_id": "AGMTechnology-FD2", "key_id": "prodfd"},
    }

    def __init__(self):
        self.BASE_URL = "https://api.ibkr.com"
        self.CLIENT_ID = "AGMTechnology-FD2"
        self.KEY_ID = "prodfd"
        self.CLIENT_PRIVATE_KEY = get_secret("IBKR_ACCOUNT_MANAGEMENT_PRIVATE_KEY")

        # Initialize token cache
        self._token = None
        self._token_expiry = 0
        self._credential_lock = RLock()
        self._tokens = {}
        self._token_context = None

    def _apply_credentials(self, master_account: str):
        """
        Temporarily switch credentials according to the requested master account id.
        Args:
            master_account (str): IBKR master account id (example: F10740574, I6413690).
        Returns:
            tuple: (original_client_id, original_key_id, original_private_key)
        """
        original = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        normalized_master_account = (
            str(master_account).strip().upper()
            if master_account
            else self.DEFAULT_MASTER_ACCOUNT
        )
        credentials = self.MASTER_ACCOUNT_CREDENTIALS.get(normalized_master_account)
        if credentials is None:
            raise ServiceError('Unsupported IBKR master account', 400, code='ibkr_master_unsupported')

        self.CLIENT_PRIVATE_KEY = get_secret("IBKR_ACCOUNT_MANAGEMENT_PRIVATE_KEY")
        self.CLIENT_ID = credentials["client_id"]
        self.KEY_ID = credentials["key_id"]
        return original

    def _credential_token_key(self):
        # A rotated private key cannot reuse a token issued under its predecessor.
        key = self.CLIENT_PRIVATE_KEY
        key_bytes = key if isinstance(key, bytes) else str(key).encode('utf-8')
        return (self.BASE_URL, self.CLIENT_ID, self.KEY_ID, hashlib.sha256(key_bytes).digest())

    def _invalidate_token(self):
        with self._credential_lock:
            self._tokens.pop(self._token_context, None)
            self._token = None
            self._token_expiry = 0

    @credential_locked
    def get_bearer_token(self):
        current_time = time.time()
        key = self._credential_token_key()
        cached = self._tokens.get(key)
        if cached and current_time < cached[1] - cached[2]:
            self._token, self._token_expiry = cached[0], cached[1]
            self._token_context = key
            logger.info("Using cached token")
            return self._token

        logger.info("Fetching new bearer token")
        url = f"{self.BASE_URL}/oauth2/api/v1/token"
        client_assertion = self.generate_client_assertion()

        # Prepare the request payload according to the API documentation
        payload = {
            "grant_type": "client_credentials",
            "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            "client_assertion": client_assertion,
            "scope": "accounts.read accounts.write bank-instructions.read bank-instructions.write clients.read clients.write echo.read echo.write enumerations.read fee-templates.read fee-templates.write instructions.read instructions.write statements.read transfers.read transfers.write sso-sessions.write sso-browser-sessions.write"
        }

        headers = {
            "Content-Type": "application/x-www-form-urlencoded"
        }

        # Send the request
        response = requests.post(url, data=payload, headers=headers, timeout=(10, 30))
        if response.status_code == 200:
            response_data = response.json()
            self._token = response_data["access_token"]
            # Calculate absolute expiry time
            lifetime = float(response_data["expires_in"])
            self._token_expiry = current_time + lifetime
            self._token_context = key
            # A 59-second token gets a 5.9-second margin, not a 300-second margin.
            self._tokens[key] = (self._token, self._token_expiry, min(30.0, max(0.0, lifetime * 0.1)))
            if len(self._tokens) > 16:
                oldest = min(self._tokens, key=lambda item: self._tokens[item][1])
                if oldest != key:
                    self._tokens.pop(oldest, None)
            logger.success(f"New token fetched, expires in {response_data['expires_in']} seconds")
            return self._token
        else:
            logger.error(f"Error {response.status_code}: {response.text}")
            return None
        
    def generate_client_assertion(self):
        # Define the JWT claims matching the Postman example
        current_time = int(time.time())
        payload = {
            "iss": self.CLIENT_ID,
            "sub": self.CLIENT_ID,
            "aud": f"{self.BASE_URL}/oauth2/api/v1/token",
            "exp": current_time + 20,  # 20 seconds from now, as in Postman
            "iat": current_time - 10   # 10 seconds ago, as in Postman
        }

        # Define the JWT headers
        headers = {
            "typ": "JWT",
            "alg": "RS256",
            "kid": self.KEY_ID
        }

        # Generate the client assertion
        client_assertion = jwt.encode(
            payload,
            self.CLIENT_PRIVATE_KEY,
            algorithm="RS256",
            headers=headers
        )

        return client_assertion

    def sign_request(self, request_body):
        """
        Sign the request body as a JWT for endpoints requiring a signed JWT.
        The JWT payload is the request body. The JWT headers use RS256 and kid.
        """
        headers = {
            "typ": "JWT",
            "alg": "RS256",
            "kid": self.KEY_ID  # From environment or config
        }

        # Create the payload by starting with a copy of the request_body 
        # and adding/overwriting JWT claims, as done in the Postman script.
        payload_claims = request_body.copy()

        current_time = int(time.time())
        
        payload_claims["iss"] = self.CLIENT_ID  # From environment or config
        payload_claims["exp"] = current_time + 1000  # Expiry in 1000 seconds (as per Postman)
        payload_claims["iat"] = current_time         # Issued at current time

        # The pyjwt library's encode function takes a dictionary as payload.
        # It handles JSON serialization and base64url encoding internally.
        signed_jwt = jwt.encode(
            payload_claims,
            self.CLIENT_PRIVATE_KEY, # Loaded PEM private key
            algorithm="RS256",
            headers=headers
        )
        
        return signed_jwt

    # Account Management API
    @credential_locked
    @handle_exception
    def list_accounts(self, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info("Getting accounts")
            logger.info(f"Base URL: {self.BASE_URL}")
            url = f"{self.BASE_URL}/gw/api/v1/accounts/status?startDate=2022-03-01&endDate=2025-06-19"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            
            headers = {
                "Authorization": f"Bearer {token}"
            }
            response = requests.get(url, headers=headers, timeout=(10, 30))
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            
            logger.success(f"Accounts fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds
    
    @credential_locked
    @handle_exception
    def get_account_details(self, account_id, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Getting account details for {account_id} with master account: {master_account}")
            url = f"{self.BASE_URL}/gw/api/v1/accounts/{account_id}/details"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            
            headers = {
                "Authorization": f"Bearer {token}"
            }

            response = requests.get(url, headers=headers, timeout=(10, 30))
            if response.status_code != 200:
                if response.status_code == 403:
                    # IBKR is reachable, but this credential set is not
                    # authorized for the requested account. This is a
                    # dependency authorization result, not an AGM server
                    # failure; preserve that distinction at the HTTP layer.
                    try:
                        ibkr_payload = response.json()
                    except ValueError:
                        ibkr_payload = {}
                    detail = (
                        ibkr_payload.get('detail')
                        if isinstance(ibkr_payload, dict)
                        else None
                    ) or 'IBKR credentials are not authorized for this account'
                    logger.warning(
                        f"IBKR account authorization denied for {account_id}: {detail}"
                    )
                    raise ServiceError(
                        message=detail,
                        status_code=403,
                        code='ibkr_account_unauthorized',
                        details={
                            'account_id': account_id,
                            'ibkr_status': response.status_code,
                        },
                    )
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            
            logger.success(f"Account details fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_registration_tasks(self, account_id, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Getting registration tasks for account {account_id}")
            url = f"{self.BASE_URL}/gw/api/v1/accounts/{account_id}/tasks?type=registration"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            headers = {
                "Authorization": f"Bearer {token}"
            }
            response = requests.get(url, headers=headers, timeout=(10, 30))
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success(f"Registration tasks fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_pending_tasks(self, account_id, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Getting pending tasks for account {account_id}")
            url = f"{self.BASE_URL}/gw/api/v1/accounts/{account_id}/tasks?type=pending"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            headers = {
                "Authorization": f"Bearer {token}"
            }
            response = requests.get(url, headers=headers, timeout=(10, 30))
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success(f"Pending tasks fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_login_messages(self, account_id, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            url = f"{self.BASE_URL}/gw/api/v1/accounts/{quote(str(account_id), safe='')}/login-messages"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            response = requests.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=30)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access=True)
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def submit_documents(self, document_submission, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info("Submitting documents to IBKR")
            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            body = {
                "accountManagementRequests": {
                    "documentSubmission": document_submission
                }
            }
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            document_submission = self.sign_request(body)
            
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt"
            }
            logger.info("Sending IBKR document submission request")
            response = requests.patch(url, headers=headers, data=document_submission)
            logger.info(f"IBKR document submission response: HTTP {response.status_code}")
            if response.status_code != 200:
                try:
                    raise_ibkr_response_error(response, account_access="/accounts" in url)
                except ServiceError as exc:
                    logger.warning("IBKR document submission rejected: " + json.dumps(safe_upstream_details(exc.details)))
                    raise
            logger.success(f"Documents submitted successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def apply_fee_template(self, account_id: str, template_name: str, master_account: str = None):
        """Apply a fee template to the specified account.

        Args:
            account_id (str): The IBKR account ID.
            template_name (str): Name of the fee template to apply.

        Returns:
            dict: API response after applying fee template.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Applying fee template {template_name} to account {account_id}")

            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            body = {
                "accountManagementRequests": {
                    "applyFeeTemplate": {
                        "accountId": account_id,
                        "templateName": template_name
                    }
                }
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt"
            }

            response = requests.patch(url, headers=headers, data=signed_jwt)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            data = response.json()
            return data
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def update_account_alias(self, account_id: str, new_alias: str, master_account: str = None):
        """Update the alias for a given account.

        Args:
            account_id (str): The account number whose alias will be updated.
            new_alias (str): Desired alias string.

        Returns:
            dict: API response after updating the alias.
        """
        # Market jobs share this connector but do not use alias operations.
        from src.utils.account_alias import validate_account_alias

        new_alias = validate_account_alias(new_alias)
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Updating alias for account {account_id} to {new_alias}")

            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            body = {
                "accountManagementRequests": {
                    "updateAccountAlias": {
                        "referenceAccountId": account_id,
                        "accountAlias": new_alias
                    }
                }
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt"
            }

            response = requests.patch(url, headers=headers, data=signed_jwt)
            response_is_json = True
            try:
                data = response.json()
                response_body = safe_alias_response(data)
            except ValueError:
                response_is_json = False
                data = None
                response_body = {'non_json_body': safe_diagnostic_text(response.text, 1000)}
            diagnostics = {
                'http_status': response.status_code,
                'body': response_body,
            }
            logger.info(f"IBKR alias update response for {account_id}: {json.dumps(diagnostics, ensure_ascii=True)}")
            if response.status_code != 200:
                try:
                    raise_ibkr_response_error(response, account_access="/accounts" in url)
                except ServiceError as exc:
                    exc.details['ibkr_alias_response'] = diagnostics
                    raise

            if not response_is_json:
                raise ServiceError('IBKR returned an invalid alias response.', 502,
                                   code='ibkr_alias_response_invalid',
                                   details={'ibkr_alias_response': diagnostics})
            # IBKR can return HTTP 200 for a processed request as well as for
            # a rejected request. The actual outcome is in the nested
            # updateAccountAlias status, not in the HTTP status code.
            alias_result = (
                data.get('fileData', {}).get('data', {}).get('updateAccountAlias', {})
                if isinstance(data, dict) else {}
            )
            if not alias_result and isinstance(data, dict):
                alias_result = data.get('data', {}).get('updateAccountAlias', {}) or data.get('updateAccountAlias', {})

            status = str(alias_result.get('status') or '').strip().upper()
            if status and status not in {'PROCESSED', 'SUCCESS', 'COMPLETED'}:
                message = alias_result.get('message') or 'IBKR rejected the account alias update'
                raise ServiceError(
                    message=f"IBKR account alias update failed: {message}",
                    status_code=422 if status == 'REJECTED' else 502,
                    code='ibkr_account_alias_update_failed',
                    details={
                        'account_id': account_id,
                        'master_account': master_account,
                        'ibkr_status': status,
                        'ibkr_request_id': alias_result.get('requestId'),
                        'ibkr_alias_response': diagnostics,
                    },
                )

            logger.success("Account alias updated successfully")
            return data
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def send_to_ibkr(self, application, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Sending application to Interactive Brokers using master account type: {master_account}")
            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            # Get OAuth2 token (refresh if needed) with the overridden credentials
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            # Sign the application payload with the overridden credentials
            signed_jwt = self.sign_request(application)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt"
            }

            response = requests.post(url, headers=headers, data=signed_jwt)
            try:
                data = response.json()
            except ValueError:
                data = None
            if response.status_code != 200:
                # IBKR validation failures are client-correctable errors, not
                # AGM/server failures. Preserve the upstream status and expose
                # only structured validation details rather than the full
                # submitted customer payload.
                validation_errors = []
                if isinstance(data, dict):
                    file_data = data.get("fileData")
                    file_data = file_data if isinstance(file_data, dict) else {}
                    file_data_data = file_data.get("data")
                    file_data_data = file_data_data if isinstance(file_data_data, dict) else {}
                    application = file_data_data.get("application")
                    application = application if isinstance(application, dict) else {}
                    errors = application.get("error", [])
                    errors = errors if isinstance(errors, list) else []
                    for item in errors:
                        if isinstance(item, dict) and item.get("value"):
                            validation_errors.append(str(item["value"]))

                upstream_status = data.get("status", response.status_code) if isinstance(data, dict) else response.status_code
                try:
                    normalized_status = int(upstream_status)
                except (TypeError, ValueError):
                    normalized_status = response.status_code
                is_validation = response.status_code == 422 or normalized_status == 422
                if is_validation:
                    message = "IBKR rejected the application validation"
                    details = {
                        "ibkr_status": normalized_status,
                        "ibkr_request_id": data.get("requestId") if isinstance(data, dict) else None,
                        "trace_id": data.get("traceId") if isinstance(data, dict) else None,
                        "validation_errors": validation_errors,
                    }
                    details = {key: value for key, value in details.items() if value not in (None, [], {})}
                    logger.warning(
                        "IBKR application validation rejected "
                        f"status={upstream_status} errors={len(validation_errors)} "
                        f"ibkr_status={normalized_status} "
                        f"ibkr_request_id={details.get('ibkr_request_id', 'n/a')} "
                        f"trace_id={details.get('trace_id', 'n/a')} "
                        f"validation_errors={' | '.join(validation_errors) or 'n/a'}"
                    )
                    raise ServiceError(
                        message,
                        status_code=422,
                        code="ibkr_validation_error",
                        details=details,
                    )

                error_message = (
                    data.get("detail") or data.get("message")
                    if isinstance(data, dict)
                    else None
                ) or response.text or "IBKR application submission failed"
                raise ServiceError(
                    str(error_message)[:200],
                    status_code=502,
                    code="ibkr_submission_failed",
                    details={"ibkr_status": response.status_code},
                )

            logger.success("Application sent to Interactive Brokers successfully")
            return data
        finally:
            # Restore original credentials to avoid side-effects
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def deposit_funds(self, master_account: str, instruction: dict) -> dict:
        """Submit a deposit instruction to IBKR.

        Args:
            master_account (str): Master account id used to select the credential set.
            client_instruction_id (str): Unique identifier for the client instruction.
            instruction (dict): Instruction details.
        Returns:
            dict: API response from IBKR.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Submitting deposit instruction for account {instruction['accountId']}")

            url = f"{self.BASE_URL}/gw/api/v1/external-cash-transfers"

            body = {
                "instructionType": "DEPOSIT",
                "instruction": instruction,
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }

            response = requests.post(url, headers=headers, data=signed_jwt)
            if response.status_code != 202:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Deposit instruction submitted successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def withdraw_funds(self, master_account: str, instruction: dict) -> dict:
        """Submit a withdrawal instruction to IBKR.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Submitting withdrawal instruction for account {instruction['accountId']}")

            url = f"{self.BASE_URL}/gw/api/v1/external-cash-transfers"

            body = {
                "instructionType": "WITHDRAWAL",
                "instruction": instruction,
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }

            response = requests.post(url, headers=headers, data=signed_jwt)
            if response.status_code != 202:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Withdrawal instruction submitted successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def transfer_position_internally(self, source_account_id: str, target_account_id: str, conid: int, transfer_quantity: int, master_account: str = None):
        """Transfer a position internally within IBKR.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Transferring position internally for account {source_account_id} to {target_account_id}")
            url = f"{self.BASE_URL}/gw/api/v1/internal-asset-transfers"
            body = {
                "instructionType": "INTERNAL_POSITION_TRANSFER",
                "instruction": {
                    "clientInstructionId": 7013044,
                    "sourceAccountId": source_account_id,
                    "targetAccountId": target_account_id,
                    "transferQuantity": transfer_quantity,
                    "tradingInstrument": {
                        "conid": conid,
                        "currency": "USD"
                    }
                }
            }
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            signed_jwt = self.sign_request(body)
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }
            response = requests.patch(url, headers=headers, data=signed_jwt)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success("Position transferred internally successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds
    
    @credential_locked
    @handle_exception
    def transfer_position_externally(self, account_id: str, client_instruction_id: int, contra_broker_account_id: str, contra_broker_dtc_code: str, quantity: int, conid: int, master_account: str = None):
        """
        Place a FOP instruction within IBKR.
        """
        try:    
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Getting position by conid {conid}")
            url = f"{self.BASE_URL}/gw/api/v1/external-asset-transfers"
            body = {
                "instructionType": "FOP",
                "instruction": {
                    "clientInstructionId": client_instruction_id,
                    "direction": "IN",
                    "accountId": account_id,
                    "contraBrokerAccountId": contra_broker_account_id,
                    "contraBrokerDtcCode": contra_broker_dtc_code,
                    "quantity": quantity,
                    "tradingInstrument": {
                        "conid": conid,
                        "currency": "USD"
                    }
                }
            }
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            signed_jwt = self.sign_request(body)
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }
            response = requests.get(url, headers=headers, data=signed_jwt)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success("Position by conid fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def transfer_positions_externally_complex(
        self,
        account_id: str,
        positions: list,
        contra_broker_info: dict,
        currency: str,
        trade_date: str,
        settle_date: str,
        master_account: str = None,
        client_instruction_id: int | None = None,
        pset_bic: str = None,
    ) -> dict:
        """Submit a COMPLEX_ASSET_TRANSFER / Basic FOP request to IBKR."""
        if not account_id or not positions or not contra_broker_info or not currency or not trade_date or not settle_date or not pset_bic:
            raise ValueError("account_id, positions, contra_broker_info, currency, trade_date, settle_date, and pset_bic are required")

        try:
            parsed_trade_date = date.fromisoformat(trade_date)
            parsed_settle_date = date.fromisoformat(settle_date)
        except (TypeError, ValueError) as exc:
            raise ValueError("trade_date and settle_date must use YYYY-MM-DD") from exc
        if parsed_settle_date < parsed_trade_date:
            raise ValueError("settle_date cannot be earlier than trade_date")

        required_broker_fields = (
            "accountType",
            "brokerName",
            "brokerAccountId",
            "country",
            "contactEmail",
            "contactPhone",
        )
        missing_fields = [field for field in required_broker_fields if not contra_broker_info.get(field)]
        if missing_fields:
            raise ValueError(f"Missing contraBrokerInfo fields: {', '.join(missing_fields)}")

        field_limits = {
            "accountType": 32,
            "brokerName": 128,
            "brokerAccountId": 64,
            "country": 64,
            "contactEmail": 64,
            "contactPhone": 16,
            "depositoryId": 64,
            "contactName": 64,
        }
        oversized_fields = [
            field for field, limit in field_limits.items()
            if contra_broker_info.get(field) is not None and len(str(contra_broker_info[field])) > limit
        ]
        if oversized_fields:
            raise ValueError(f"contraBrokerInfo fields exceed IBKR limits: {', '.join(oversized_fields)}")
        if len(str(account_id)) > 32 or len(str(currency)) > 3:
            raise ValueError("account_id or currency exceeds IBKR limits")

        normalized_positions = []
        for position in positions:
            if not position.get("conid") or position.get("quantity") is None:
                raise ValueError("Each position requires conid and quantity")
            normalized_positions.append({
                "conid": position["conid"],
                "quantity": position["quantity"],
            })

        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            instruction_id = client_instruction_id or int(time.time() * 1000)
            body = {
                "instructionType": "COMPLEX_ASSET_TRANSFER",
                "instruction": {
                    "clientInstructionId": instruction_id,
                    "direction": "OUT",
                    "accountId": account_id,
                    "currency": currency,
                    "positions": normalized_positions,
                    "contraBrokerInfo": {
                        **contra_broker_info,
                    },
                    "nonDisclosedDetail": {
                        "tradeDate": trade_date,
                        "settleDate": settle_date,
                        "psetBic": pset_bic,
                    },
                },
            }
            url = f"{self.BASE_URL}/gw/api/v2/external-asset-transfers"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            signed_jwt = self.sign_request(body)
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }
            response = requests.post(url, headers=headers, data=signed_jwt, timeout=120)
            if response.status_code != 202:
                if response.status_code == 422:
                    rejected = response.json()
                    if isinstance(rejected.get('instructionResult'), dict) and rejected['instructionResult'].get('instructionStatus') == 'REJECTED':
                        return rejected
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success("Complex asset transfer submitted successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def change_financial_information(self, account_id: str, new_financial_information: dict = None, master_account: str = None):
        """Change financial information for a given account."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Changing financial information for account {account_id}")

            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            body = {
                "accountManagementRequests": {
                    "changeFinancialInformation": {
                        "accountId": account_id,
                        "newFinancialInformation": new_financial_information or {},
                    }
                }
            }

            if not body["accountManagementRequests"]["changeFinancialInformation"]["newFinancialInformation"]:
                raise ServiceError("At least one financial information field is required", status_code=400, code="validation_error")

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }

            response = requests.patch(url, headers=headers, data=signed_jwt)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Financial information changed successfully")
            data = response.json()
            return data
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @handle_exception
    def change_investment_experience(self, account_id: str, investment_experience: dict = None, master_account: str = None):
        """Backward-compatible wrapper for legacy callers."""
        return self.change_financial_information(
            account_id=account_id,
            new_financial_information={"investmentExperience": investment_experience} if investment_experience else {},
            master_account=master_account,
        )

    @credential_locked
    @handle_exception
    def add_trading_permissions(self, account_id: str, trading_permissions: list = None, master_account: str = None) -> dict:
        """Add trading permissions to the given account.

        Args:
            account_id (str): IBKR account id that will receive the permissions.
            trading_permissions (list): List of trading permission dictionaries as required by IBKR.
            documents (list | None): Optional list of DocumentSubmission items (already built). Defaults to empty list.
            master_account (str | None): Credential set to use (``ad`` or ``br``). Defaults to ``None`` to use current creds.

        Returns:
            dict: API response from IBKR.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Adding trading permissions for account {account_id}")

            if not trading_permissions:
                raise ServiceError("Trading permissions are required", status_code=400, code="validation_error")

            # IBKR's wildcard country enum is title-cased exactly as ``All``.
            # Preserve ordinary ISO/name values supplied by callers.
            trading_permissions = _normalize_trading_permission_countries(trading_permissions)

            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            body = {
                "accountManagementRequests": {
                    "addTradingPermissions": {
                        "tradingPermissions": trading_permissions,
                        "accountId": account_id,
                    }
                }
            }

            logger.info(f"Body: {body}")

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }

            response = requests.patch(url, headers=headers, data=signed_jwt)
            if response.status_code != 200:
                try:
                    ibkr_payload = response.json()
                except ValueError:
                    ibkr_payload = {}

                permission_result = (
                    ibkr_payload.get('fileData', {}).get('data', {}).get('addTradingPermissions', {})
                    if isinstance(ibkr_payload, dict) else {}
                )
                ibkr_errors = permission_result.get('error', []) if isinstance(permission_result, dict) else []
                validation_errors = [
                    error.get('value')
                    for error in ibkr_errors
                    if isinstance(error, dict) and isinstance(error.get('value'), str) and error.get('value').strip()
                ]

                if response.status_code in (400, 422) and validation_errors:
                    raise ServiceError(
                        message='IBKR rejected the trading permissions request.',
                        status_code=response.status_code,
                        code='ibkr_trading_permissions_rejected',
                        details={
                            'account_id': account_id,
                            'ibkr_status': permission_result.get('status'),
                            'ibkr_request_id': permission_result.get('requestId') or ibkr_payload.get('requestId'),
                            'validation_errors': validation_errors,
                        },
                    )

                raise_ibkr_response_error(response, account_access=True)

            logger.success("Trading permissions added successfully")
            data = response.json()
            return data
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def add_clp_capability(self, account_id: str, document_submission: dict = None, master_account: str = None) -> dict:
        """Add trading permissions to the given account.

        Args:
            account_id (str): IBKR account id that will receive the permissions.
            master_account (str | None): Credential set to use (``ad`` or ``br``). Defaults to ``None`` to use current creds.

        Returns:
            dict: API response from IBKR.
        """
        logger.info("Starting CLP capability workflow")
        if not document_submission:
            logger.warning("CLP capability request not sent: document submission is required")
            raise ServiceError("Document submission is required", status_code=400, code="validation_error")

        logger.info("CLP capability: submitting required documents first")
        try:
            self.submit_documents(document_submission=document_submission, master_account=master_account)
        except ServiceError:
            logger.warning("CLP capability request not sent: document submission failed")
            raise
        logger.info("CLP capability: document submission completed")
        original_creds = self._apply_credentials(master_account)
        try:
            logger.info("Preparing IBKR CLP capability request")

            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            body = {
                "accountManagementRequests": {
                    "addCLPCapability": {
                        "accountId": account_id,
                    }
                }
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }

            logger.info("Sending IBKR CLP capability request")
            response = requests.patch(url, headers=headers, data=signed_jwt)
            logger.info(f"IBKR CLP capability response: HTTP {response.status_code}")
            if response.status_code != 200:
                try:
                    raise_ibkr_response_error(response, account_access="/accounts" in url)
                except ServiceError as exc:
                    logger.warning("IBKR CLP capability rejected: " + json.dumps(safe_upstream_details(exc.details)))
                    raise

            logger.success("IBKR CLP capability request completed successfully")
            data = response.json()
            return data
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def close_account(self, account_id: str = None, close_reason: str = None, master_account: str = None) -> dict:
        """Submit an account-close request through IBKR's account management endpoint."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Closing account {account_id}")

            if not account_id:
                raise ServiceError("Account id is required", status_code=400, code="validation_error")
            if not close_reason:
                raise ServiceError("close_reason is required", status_code=400, code="validation_error")

            url = f"{self.BASE_URL}/gw/api/v1/accounts"
            body = {
                "accountManagementRequests": {
                    "accountClose": {
                        "accountId": account_id,
                        "closeReason": close_reason,
                    }
                }
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }

            response = requests.patch(url, headers=headers, data=signed_jwt)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Account close submitted successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def change_account_holder_detail(self, account_id: str, holder_details: dict, master_account: str):
        """Submit one account-scoped profile update, with no automatic write retry."""
        from src.components.clients.holder_updates import validate_changes, parse_update_result
        if not account_id or not master_account or not (holder_details.get('id') or holder_details.get('externalId')):
            raise ServiceError('Account, master and holder identity are required.', 400, code='holder_update_invalid')
        validate_changes({k: v for k, v in holder_details.items() if k not in {'id', 'externalId'}})
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            token = self.get_bearer_token()
            if not token:
                raise ServiceError('IBKR authentication is unavailable.', 502)
            body = {'accountManagementRequests': {'changeAccountHolderDetail': {
                'accountId': account_id, 'newAccountHolderDetails': [holder_details],
            }}}
            response = requests.patch(
                f'{self.BASE_URL}/gw/api/v1/accounts',
                headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/jwt'},
                data=self.sign_request(body), timeout=120,
            )
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access=True)
            try:
                data = response.json()
            except ValueError:
                raise ServiceError('IBKR returned an unreadable update result. Verify in IBKR Portal before resubmitting.', 502, code='ibkr_holder_result_unknown')
            return parse_update_result(data, account_id)
        except (requests.Timeout, requests.ConnectionError):
            raise ServiceError('IBKR response could not be confirmed. Verify the profile and pending requests in IBKR Portal before resubmitting.', 502, code='ibkr_holder_result_unknown')
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def change_account_holder_external_id(self, accountId:str, entityId: str, external_id: str, master_account: str = None) -> dict:
        """Change account holder external id via account management PATCH endpoint."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info("Changing account holder external id")

            if not accountId:
                raise ServiceError("Account id is required", status_code=400, code="validation_error")
            if not entityId:
                raise ServiceError("Entity id is required", status_code=400, code="validation_error")
            if not external_id:
                raise ServiceError("External id is required", status_code=400, code="validation_error")

            url = f"{self.BASE_URL}/gw/api/v1/accounts"

            body = {
                "accountManagementRequests": {
                    "changeAccountHolderDetail": {
                        "newAccountHolderDetails": [
                            {
                                "id": entityId,
                                "externalId": "test",
                            }
                        ],
                        "accountId": accountId,
                    }
                }
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }

            response = requests.patch(url, headers=headers, data=signed_jwt)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Account holder external id changed successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def view_withdrawable_cash(self, master_account: str, account_id: str, client_instruction_id: str):
        """View the withdrawable cash for the given account.

        Args:
            master_account (str): Master account id (example: F10740574, I6413690).
            account_id (str): The IBKR account ID.
            client_instruction_id (str): The client instruction ID.
        Returns:
            dict: The withdrawable cash.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Viewing withdrawable cash for account {account_id}")
            url = f"{self.BASE_URL}/gw/api/v1/external-cash-transfers/query"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            headers = {
                "Authorization": f"Bearer {token}"
            }
            body = {
                "instructionType": "QUERY_WITHDRAWABLE_FUNDS",
                "instruction": {
                    "clientInstructionId": client_instruction_id,
                    "accountId": account_id,
                    "currency": "USD"
                }
            }
            signed_jwt = self.sign_request(body)
            response = requests.post(url, headers=headers, data=signed_jwt)
            if response.status_code < 200 or response.status_code >= 300:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def view_active_bank_instructions(self, master_account: str, account_id: str, client_instruction_id: str, bank_instruction_method: str):
        """View the active bank instructions for the given account.

        Args:
            master_account (str): Master account id (example: F10740574, I6413690).
            account_id (str): The IBKR account ID.
            client_instruction_id (str): The client instruction ID.
            bank_instruction_method (str): The bank instruction method.
        Returns:    
            dict: The active bank instructions.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Viewing active bank instructions for account {account_id}")
            url = f"{self.BASE_URL}/gw/api/v1/bank-instructions/query"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            headers = {
                "Authorization": f"Bearer {token}"
            }
            body = {
                "instructionType": "QUERY_BANK_INSTRUCTION",
                "instruction": {
                    "clientInstructionId": client_instruction_id,
                    "accountId": account_id,
                    "bankInstructionMethod": bank_instruction_method
                }
            }
            signed_jwt = self.sign_request(body)
            response = requests.post(url, headers=headers, data=signed_jwt)
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_status_of_instruction(self, client_instruction_id: str, master_account: str):
        """Get the status of an instruction via IBKR API."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Getting status of instruction for client instruction {client_instruction_id}")
            url = f"{self.BASE_URL}/gw/api/v1/client-instructions/{client_instruction_id}"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            headers = {
                "Authorization": f"Bearer {token}"
            }
            response = requests.get(url, headers=headers)
            # IBKR uses 208 for some successfully processed instruction-query
            # responses. The response body contains the authoritative result.
            if response.status_code not in (200, 208):
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success(f"Status of instruction fetched successfully")
            data = response.json()
            return data
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_external_transfer_status(self, master_account: str, instruction_id: str = None, client_instruction_id: str = None):
        """Read a persisted transfer identity, including recovery after a lost POST response."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            identity = instruction_id or client_instruction_id
            if not identity or not str(identity).isdigit():
                raise ServiceError('A numeric saved instruction reference is required', 400)
            resource = 'instructions' if instruction_id else 'client-instructions'
            response = requests.get(
                f'{self.BASE_URL}/gw/api/v1/{resource}/{identity}',
                headers={'Authorization': f'Bearer {self.get_bearer_token()}'}, timeout=40,
            )
            if response.status_code not in (200, 208):
                raise_ibkr_response_error(response)
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_recent_instructions(
        self,
        account_id: str,
        client_instruction_id: str,
        days_to_go_back: int = 7,
        transaction_type: str = None,
        master_account: str = None,
    ) -> dict:
        """Query recent account transactions without submitting a transaction.

        IBKR documents this endpoint as ``QUERY_RECENT_INSTRUCTIONS`` and limits
        ``daysToGoBack`` to seven days. ``client_instruction_id`` identifies the
        read-only query request itself; it does not create or modify an instruction.
        """
        if not account_id:
            raise ValueError("account_id is required")
        if not client_instruction_id:
            raise ValueError("client_instruction_id is required")
        if not 1 <= int(days_to_go_back) <= 7:
            raise ValueError("days_to_go_back must be between 1 and 7")

        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            url = f"{self.BASE_URL}/gw/api/v1/instructions/query"
            instruction = {
                "clientInstructionId": str(client_instruction_id),
                "accountId": account_id,
                "transactionHistory": {"daysToGoBack": int(days_to_go_back)},
            }
            if transaction_type:
                instruction["transactionType"] = transaction_type

            body = {
                "instructionType": "QUERY_RECENT_INSTRUCTIONS",
                "instruction": instruction,
            }
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt",
            }
            response = requests.post(url, headers=headers, data=signed_jwt)
            if response.status_code < 200 or response.status_code >= 300:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_account_statements(
        self,
        account_id: str,
        start_date: str,
        end_date: str,
        master_account: str = None,
        language: str = 'en'
    ):
        """Get account statements via IBKR API."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(
                f"Fetching statements for account {account_id} from {start_date} to {end_date} in language {language}"
            )

            url = f"{self.BASE_URL}/gw/api/v1/statements"
            
            body = {
                "accountId": account_id,
                "startDate": start_date,
                "endDate": end_date,
                "mimeType": "application/pdf",
                "language": language,
            }

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            signed_jwt = self.sign_request(body)

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/jwt"
            }

            response = requests.post(url, headers=headers, data=signed_jwt, timeout=(10, 120))
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            document = statement_document(response)
            logger.success("Statements fetched successfully")
            return document

        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_available_statements(self, account_id: str, master_account: str = None):
        """Get available statements via IBKR API."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Fetching available statements for account {account_id}")

            url = f"{self.BASE_URL}/gw/api/v1/statements/available?accountId={account_id}"
            
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            headers = {
                "Authorization": f"Bearer {token}"
            }

            response = requests.get(url, headers=headers)
            
            if response.status_code != 200:
                 raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Available statements fetched successfully")
            return response.json()

        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    # Enums
    @credential_locked
    @handle_exception
    def get_forms(self, forms: list = None, master_account: str = None):
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info("Getting forms")
            url = f"{self.BASE_URL}/gw/api/v1/forms?fromDate=2016-10-20&toDate=&getDocs=T"
            if forms:
                forms = ",".join(str(f) for f in forms)
                url += f"&formNo={forms}"
            
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            headers = {
                "Authorization": f"Bearer {token}"
            }
            import base64
            import io
            import zipfile

            response = requests.get(url, headers=headers)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success(f"Form fetched successfully")
            result = response.json()

            # Filter formDetails to only English forms
            form_details = result.get('formDetails')
            if form_details and isinstance(form_details, list):
                en_forms = [f for f in form_details if f.get('language') == 'en']
                result['formDetails'] = en_forms
            else:
                en_forms = []

            file_data = result.get('fileData')
            if file_data and 'data' in file_data:
                file_name = file_data.get('name')
                data_b64 = file_data['data']
                if file_name and file_name.endswith('.zip') and en_forms:
                    # Extract the PDF matching the English form fileName
                    pdf_file_name = en_forms[0].get('fileName')
                    zip_bytes = base64.b64decode(data_b64)
                    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
                        if pdf_file_name and pdf_file_name in zf.namelist():
                            with zf.open(pdf_file_name) as pdf_file:
                                pdf_bytes = pdf_file.read()
                                pdf_b64 = base64.b64encode(pdf_bytes).decode('utf-8')
                                file_data['data'] = pdf_b64
                                file_data['name'] = pdf_file_name
                        else:
                            logger.error(f'English PDF file {pdf_file_name} not found in ZIP archive')
                            # fallback: first PDF in zip
                            for name in zf.namelist():
                                if name.lower().endswith('.pdf'):
                                    with zf.open(name) as pdf_file:
                                        pdf_bytes = pdf_file.read()
                                        pdf_b64 = base64.b64encode(pdf_bytes).decode('utf-8')
                                        file_data['data'] = pdf_b64
                                        file_data['name'] = name
                                        break
                elif file_name and file_name.endswith('.pdf') and en_forms:
                    # Only keep fileData if it matches an English form
                    if file_name != en_forms[0].get('fileName'):
                        logger.info(f'PDF file {file_name} does not match English form {en_forms[0].get("fileName")}')
                        file_data['data'] = ''
            return result
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_security_questions(self):
        """Retrieve list of security questions from IBKR."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials('I6413690')
            logger.info("Fetching security questions")

            url = f"{self.BASE_URL}/gw/api/v1/enumerations/security-questions"

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            headers = {"Authorization": f"Bearer {token}"}

            response = requests.get(url, headers=headers)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Security questions fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_product_country_bundles(self):
        """Retrieve enumeration list for product country bundles from IBKR."""
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials('I6413690')
            logger.info("Fetching product country bundles enumerations")

            url = f"{self.BASE_URL}/gw/api/v1/enumerations/product-country-bundles"

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            headers = {"Authorization": f"Bearer {token}"}

            response = requests.get(url, headers=headers)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Product country bundles fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_complex_asset_transfer_brokers(self):
        """Retrieve IBKR's accepted broker/custodian names for Basic FOP transfers."""
        original_creds = self._apply_credentials('I6413690')
        try:
            url = f"{self.BASE_URL}/gw/api/v1/enumerations/complex-asset-transfer"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            response = requests.get(url, headers={"Authorization": f"Bearer {token}"})
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Complex asset transfer broker enumeration fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_wire_instructions(self, master_account: str, account_id: str, currency: str = "USD") -> dict:
        """Retrieve wire instructions for a given account & currency.

        Args:
            master_account (str): Master account id used to select the credential set.
            account_id (str): IBKR account ID.
            currency (str, optional): Currency code (e.g., "USD"). Defaults to "USD".
        Returns:
            dict: IBKR wire instruction details.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            logger.info(f"Fetching wire instructions for account {account_id} ({currency})")

            url = f"{self.BASE_URL}/gw/api/v1/enumerations/wire-instructions?accountId={account_id}&currency={currency}"

            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")

            headers = {"Authorization": f"Bearer {token}"}

            response = requests.get(url, headers=headers)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)

            logger.success("Wire instructions fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_financial_ranges(self):
        """Get the account screenings.
        Args:
            account_id (str): The account id to get the screenings for.
        Returns:
            dict: The account screenings.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials('I6413690')
            url = f"{self.BASE_URL}/gw/api/v1/enumerations/fin-info-ranges?currency=USD"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            headers = {
                "Authorization": f"Bearer {token}"
            }
            response = requests.get(url, headers=headers)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success("Financial ranges fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    @credential_locked
    @handle_exception
    def get_business_and_occupation(self):
        """Get the business and occupation.
        Returns:
            dict: The business and occupation.
        """
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials('I6413690')
            url = f"{self.BASE_URL}/gw/api/v1/enumerations/business-and-occupation"
            token = self.get_bearer_token()
            if not token:
                raise Exception("No token found")
            headers = {
                "Authorization": f"Bearer {token}"
            }
            response = requests.get(url, headers=headers)
            if response.status_code != 200:
                raise_ibkr_response_error(response, account_access="/accounts" in url)
            logger.success("Business and occupation fetched successfully")
            return response.json()
        finally:
            self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

    def _build_daily_agreement_document(self, form_number, master_account, timestamp):
        form_response = self.get_forms(forms=[form_number], master_account=master_account) or {}
        form_details = form_response.get('formDetails') or []
        file_data = form_response.get('fileData') or {}

        if len(form_details) == 0:
            return None, {
                "formNumber": _normalize_form_number(form_number),
                "formName": None,
                "fileName": None,
                "status": "Skipped",
                "message": "Form details were not returned by IBKR.",
            }

        form = form_details[0]
        encoded_data = file_data.get('data')
        missing_fields = [
            field
            for field in ("fileName", "fileLength", "sha1Checksum")
            if form.get(field) in (None, "")
        ]
        if not encoded_data:
            return None, {
                "formNumber": _normalize_form_number(form.get('formNumber') or form_number),
                "formName": form.get('formName'),
                "fileName": form.get('fileName'),
                "status": "Skipped",
                "message": "Form file data was not returned by IBKR.",
            }
        if missing_fields:
            return None, {
                "formNumber": _normalize_form_number(form.get('formNumber') or form_number),
                "formName": form.get('formName'),
                "fileName": form.get('fileName'),
                "status": "Skipped",
                "message": f"Form is missing required field(s): {', '.join(missing_fields)}.",
            }

        import base64
        try:
            raw_pdf = base64.b64decode(encoded_data, validate=True)
            valid_length = int(form.get('fileLength')) == len(raw_pdf)
        except (ValueError, TypeError):
            raise ServiceError('Agreement PDF data or length is invalid', 422)
        if (_normalize_form_number(form.get('formNumber')) != _normalize_form_number(form_number)
                or file_data.get('name') != form.get('fileName')
                or not raw_pdf.startswith(b'%PDF-')
                or not valid_length
                or hashlib.sha1(raw_pdf).hexdigest() != str(form.get('sha1Checksum') or '').lower()):
            raise ServiceError('Agreement PDF identity, length or checksum does not match its metadata', 422)
        if len(raw_pdf) > 10 * 1024 * 1024:
            raise ServiceError('Agreement PDF exceeds the 10 MB file limit', 422)

        document = {
            "attachedFile": {
                "fileName": form.get("fileName"),
                "fileLength": str(form.get("fileLength")),
                "sha1Checksum": form.get("sha1Checksum"),
            },
            "payload": {
                "mimeType": "application/pdf",
                "data": encoded_data,
            },
            "formNumber": _normalize_form_number(form.get("formNumber") or form_number),
            "execLoginTimestamp": int(timestamp),
            "execTimestamp": int(timestamp),
        }

        result = {
            "formNumber": _normalize_form_number(document["formNumber"]),
            "formName": form.get('formName'),
            "fileName": document["attachedFile"]["fileName"],
            "status": "Prepared",
            "message": None,
        }

        return {"document": document}, result

    def _extract_process_document_results(self, ibkr_response):
        if not isinstance(ibkr_response, dict):
            return []

        candidates = [
            ibkr_response.get('processDocuments'),
            ibkr_response.get('data', {}).get('processDocuments') if isinstance(ibkr_response.get('data'), dict) else None,
            ibkr_response.get('fileData', {}).get('data', {}).get('processDocuments') if isinstance(ibkr_response.get('fileData'), dict) and isinstance(ibkr_response.get('fileData', {}).get('data'), dict) else None,
        ]

        for candidate in candidates:
            if isinstance(candidate, dict) and isinstance(candidate.get('documents'), list):
                return candidate.get('documents')

        if isinstance(ibkr_response.get('documents'), list):
            return ibkr_response.get('documents')

        return []

    def _merge_daily_agreement_response(self, prepared_results, ibkr_response):
        response_results = self._extract_process_document_results(ibkr_response)
        if isinstance(ibkr_response, dict) and ibkr_response.get('hasError'):
            response_results = []
        responses_by_form = {}
        for row in response_results:
            if isinstance(row, dict):
                responses_by_form.setdefault(_normalize_form_number(row.get('formNumber')), []).append(row)
        results = []
        for prepared in prepared_results:
            result = dict(prepared)
            if result.get('status') == 'Skipped':
                results.append(result)
                continue
            rows = responses_by_form.get(_normalize_form_number(result.get('formNumber')), [])
            if len(rows) != 1:
                result.update(status='Unconfirmed', message='IBKR did not return one explicit outcome for this form.')
            else:
                row = rows[0]
                status = row.get('status') or row.get('state') or row.get('result')
                result.update(status='Rejected' if row.get('error') else status or 'Unconfirmed',
                              message=row.get('message') or row.get('description') or row.get('error'))
            results.append(result)
        return results

    @credential_locked
    @handle_exception
    def submit_all_agreements(self, master_account: str = None, forms: list = None, *, dry_run: bool = False):
        if not master_account:
            raise ServiceError('master_account is required for daily agreement submission', 422)
        original_creds = (self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY)
        try:
            original_creds = self._apply_credentials(master_account)
            resolved_master_account = str(master_account).strip().upper()
            form_numbers = list(dict.fromkeys(_normalize_form_number(n) for n in (DAILY_AGREEMENT_FORM_NUMBERS if forms is None else forms)))
            if not form_numbers:
                raise ServiceError('At least one agreement form is required', 422)
            if '5001' in form_numbers:
                raise ServiceError('Tax form 5001 must be included with each application, not daily agreements', 422)
            timestamp = _ibkr_timestamp()
            url = f"{self.BASE_URL}/gw/api/v1/accounts/documents"
            logger.info(
                f"Submitting all agreements for master_account={resolved_master_account}. "
                f"forms_requested={len(form_numbers)}"
            )

            documents = []
            results = []
            for form_number in form_numbers:
                try:
                    built_document, result = self._build_daily_agreement_document(
                        form_number=form_number,
                        master_account=resolved_master_account,
                        timestamp=timestamp,
                    )
                    if built_document:
                        document = built_document.get("document")
                        payload = document.get("payload") or {}
                        attached_file = document.get("attachedFile") or {}
                        encoded_data = payload.get("data") or ""
                        logger.info(
                            f"Prepared agreement form={document.get('formNumber')} "
                            f"file={attached_file.get('fileName')} "
                            f"fileLength={attached_file.get('fileLength')} "
                            f"sha1_len={len(str(attached_file.get('sha1Checksum') or ''))} "
                            f"payload_data_chars={len(encoded_data)}"
                        )
                        documents.append(document)
                    results.append(result)
                except Exception as exc:
                    logger.info(
                        f"Failed to prepare agreement form={_normalize_form_number(form_number)}: {exc}"
                    )
                    results.append({
                        "formNumber": _normalize_form_number(form_number),
                        "formName": None,
                        "fileName": None,
                        "status": "Skipped",
                        "message": str(exc),
                    })

            if len(documents) != len(form_numbers):
                logger.error("Agreement preparation is incomplete. No daily agreement POST was made.")
                return {
                    "ok": False,
                    "masterAccount": resolved_master_account,
                    "formsRequested": len(form_numbers),
                    "documentsPrepared": len(documents),
                    "accepted": 0,
                    "rejected": 0,
                    "skipped": sum(result["status"] == "Skipped" for result in results),
                    "results": results,
                    "ibkrResponse": None,
                }

            batches = _agreement_batches(documents)
            batch_metadata = [
                {'batch': index, 'formNumbers': [doc['formNumber'] for doc in batch],
                 'requestBytes': len(json.dumps(_agreement_body(batch)).encode('ascii')),
                 'signedBytesBound': _agreement_signed_bound(batch)}
                for index, batch in enumerate(batches, 1)
            ]
            if dry_run:
                return {'ok': False, 'ready': True, 'submitted': False,
                        'masterAccount': resolved_master_account, 'formsRequested': len(form_numbers),
                        'documentsPrepared': len(documents),
                        'requestBytes': sum(row['requestBytes'] for row in batch_metadata),
                        'batches': batch_metadata, 'accepted': 0, 'rejected': 0, 'skipped': 0, 'results': results}

            # Sign and size-check the entire plan before making any broker POST.
            signed_batches = [self.sign_request(_agreement_body(batch)) for batch in batches]
            for signed, metadata in zip(signed_batches, batch_metadata):
                metadata['signedBytes'] = len(signed.encode('ascii'))
                if metadata['signedBytes'] > DAILY_AGREEMENT_MAX_SIGNED_BYTES:
                    raise ServiceError('Signed agreement batch exceeds the safe request size; no batch submitted',
                                       422, code='ibkr_agreement_too_large')
            token = self.get_bearer_token()
            if not token:
                raise ServiceError('IBKR authentication did not return a token', 502, code='ibkr_authentication_failed')
            headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/jwt'}
            prepared_by_form = {row['formNumber']: row for row in results}
            results = [{**row, 'status': 'NotSubmitted', 'message': 'Batch has not been submitted.'} for row in results]
            outcomes = {}
            completed_batches = []
            for signed, metadata, batch in zip(signed_batches, batch_metadata, batches):
                logger.info(f"Daily agreement batch={metadata['batch']}/{len(batches)} "
                            f"forms={len(batch)} signed_bytes={metadata['signedBytes']}")
                try:
                    response = requests.post(url, headers=headers, data=signed, timeout=(10, 120))
                    if response.status_code != 200:
                        raise_ibkr_response_error(response, account_access=True)
                    ibkr_response = response.json()
                    if not isinstance(ibkr_response, dict):
                        ibkr_response = {}
                except (requests.exceptions.RequestException, ValueError) as exc:
                    failure = ServiceError('IBKR agreement submission outcome is unknown; reconcile before retrying',
                                           502, code='ibkr_submission_unknown')
                    failure.details['ibkr_message'] = safe_diagnostic_text(f'Submission transport/response failure: {type(exc).__name__}: {exc}')
                    failure.details.update(_agreement_failure_details(metadata, batches, outcomes))
                    failure.details['agreement_completed_batches'] = completed_batches
                    raise failure from None
                except ServiceError as exc:
                    exc.details.update(_agreement_failure_details(metadata, batches, outcomes))
                    exc.details['agreement_completed_batches'] = completed_batches
                    if exc.status_code < 500:
                        logger.warning('Daily agreement broker rejection: ' + json.dumps(safe_upstream_details(exc.details)))
                    raise
                batch_results = self._merge_daily_agreement_response(
                    [prepared_by_form[doc['formNumber']] for doc in batch], ibkr_response)
                outcomes.update({row['formNumber']: row for row in batch_results})
                completed_batches.append({**metadata,
                    'requestId': ibkr_response.get('requestId'), 'dateSubmitted': ibkr_response.get('dateSubmitted')})
                if not all(_is_accepted_status(row.get('status')) for row in batch_results):
                    for row in batch_results:
                        if not _is_accepted_status(row.get('status')):
                            logger.error('Daily agreement form outcome: ' + json.dumps({
                                'batch': metadata['batch'], 'form': row['formNumber'],
                                'status': safe_diagnostic_text(row.get('status'), 80),
                                'message': safe_diagnostic_text(row.get('message'))}))
                    logger.error(f"Daily agreement batch={metadata['batch']} has rejected/unconfirmed forms; "
                                 'remaining batches were not submitted; reconcile before retrying')
                    break
            results = [outcomes.get(row['formNumber'], row) for row in results]
            accepted = sum(_is_accepted_status(row.get('status')) for row in results)
            rejected = sum(_is_rejected_status(row.get('status')) for row in results)
            ok = accepted == len(form_numbers)
            log = logger.info if ok else logger.error
            log(f'Daily agreements outcomes accepted={accepted} rejected_or_unconfirmed={rejected} skipped=0')
            single_receipt = completed_batches[0] if len(completed_batches) == 1 else {}
            return {'ok': ok, 'submitted': True, 'masterAccount': resolved_master_account,
                    'formsRequested': len(form_numbers), 'documentsPrepared': len(documents),
                    'accepted': accepted, 'rejected': rejected, 'skipped': 0, 'results': results,
                    'batches': completed_batches, 'requestId': single_receipt.get('requestId'),
                    'dateSubmitted': single_receipt.get('dateSubmitted')}

        finally:
            if original_creds:
                self.CLIENT_ID, self.KEY_ID, self.CLIENT_PRIVATE_KEY = original_creds

# Apply the retry decorator to all public methods that make HTTP requests
for _method_name in [
    'get_bearer_token',
    'list_accounts',
    'get_account_details',
    'get_registration_tasks',
    'get_pending_tasks',
    'submit_documents',
    'apply_fee_template',
    'update_account_alias',
    'process_documents',
    'send_to_ibkr',
    'get_forms',
    'get_security_questions',
    'update_account_email',
    'add_trading_permissions',
    'get_exchange_bundles',
    'deposit_funds',
    'get_wire_instructions',
    'change_financial_information',
    'close_account',
    'get_account_statements',
    'get_available_statements',
]:
    if 'IBKRWebAPI' in globals() and hasattr(IBKRWebAPI, _method_name):
        setattr(
            IBKRWebAPI,
            _method_name,
            retry_on_connection_error(read_only=_method_name in {
                'list_accounts', 'get_account_details', 'get_registration_tasks', 'get_pending_tasks',
            })(getattr(IBKRWebAPI, _method_name))
        )
