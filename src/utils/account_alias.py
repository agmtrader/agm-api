"""Application limits for aliases submitted to IBKR."""

from src.utils.exception import ServiceError


ACCOUNT_ALIAS_MAX_LENGTH = 63


def validate_account_alias(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.strip()) > ACCOUNT_ALIAS_MAX_LENGTH:
        raise ServiceError(
            f'Alias must be between 1 and {ACCOUNT_ALIAS_MAX_LENGTH} characters.',
            400,
        )
    return value.strip()
