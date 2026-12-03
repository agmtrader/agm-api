"""Current management-commission splits and their transactional audit history."""
import json
import re
from decimal import Decimal, InvalidOperation

from flask import g
from sqlalchemy import text

from src.utils.connectors.supabase import db
from src.utils.exception import ServiceError

EDITOR_EMAIL = 'cr@agmtechnology.com'
HOUSE_VIEWER_EMAILS = {EDITOR_EMAIL, 'aa@agmtechnology.com'}
HOUSE_RECIPIENTS = {'AGM', 'AGA'}


def _principal(write=False):
    user = getattr(g, 'current_user', {}) or {}
    email = str(user.get('email') or '').strip().lower()
    scopes = set(str(user.get('scopes') or '').split())
    if not user.get('id'):
        raise ServiceError('Authentication required', 401)
    if 'all' not in scopes or not email.endswith('@agmtechnology.com'):
        raise ServiceError('Staff access required', 403)
    can_edit = email == EDITOR_EMAIL
    if write and not can_edit:
        raise ServiceError('Only Cris can maintain overrides', 403)
    return user, can_edit


def _account(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Z][A-Z0-9]{1,31}', value):
        raise ServiceError('A valid account number is required', 400)
    return value


def _visible_allocations(allocations, privileged):
    return {name: float(value) for name, value in allocations.items()
            if privileged or name.strip().upper() not in HOUSE_RECIPIENTS}


def _row(row, privileged):
    result = dict(row)
    result['allocations'] = _visible_allocations(result['allocations'], privileged)
    for key in ('created_at', 'updated_at'):
        result[key] = result[key].isoformat()
    result['updated_by'] = str(result['updated_by']) if result['updated_by'] else None
    return result


def _snapshot(value, privileged):
    if value is None:
        return None
    return {'advisor': value['advisor'], 'allocations': _visible_allocations(value['allocations'], privileged)}


def read_overrides():
    user, can_edit = _principal()
    privileged = str(user.get('email') or '').strip().lower() in HOUSE_VIEWER_EMAILS

    @db.with_session(commit=False)
    def read(session):
        rows = session.execute(text('SELECT * FROM public.management_commission_overrides ORDER BY account')).mappings().all()
        result = {'rows': [_row(row, privileged) for row in rows], 'can_edit': can_edit,
                  'can_view_house': privileged, 'advisors': [], 'recipients': [], 'accounts': []}
        if can_edit:
            # Workbook labels are preserved, including names which differ from today's advisor directory.
            advisors = {row['advisor'] for row in rows}
            advisors.update(session.execute(text('SELECT name FROM public.advisor WHERE name IS NOT NULL')).scalars())
            recipients = {name for row in rows for name in row['allocations']}
            recipients.update(advisors)
            accounts = {row['account'] for row in rows}
            accounts.update(session.execute(text('SELECT ibkr_account_number FROM public.account WHERE ibkr_account_number IS NOT NULL')).scalars())
            result.update(advisors=sorted(advisors), recipients=sorted(recipients), accounts=sorted(accounts))
        return result

    return read()


def read_override_history(account, before_version=None):
    user, _ = _principal()
    privileged = str(user.get('email') or '').strip().lower() in HOUSE_VIEWER_EMAILS
    account = _account(account)
    if before_version is not None:
        if not str(before_version).isdigit() or not 1 <= int(before_version) <= 2147483647:
            raise ServiceError('Invalid history cursor', 400)
        before_version = int(before_version)

    @db.with_session(commit=False)
    def read(session):
        if not session.execute(text('SELECT 1 FROM public.management_commission_overrides WHERE account=:account'), {'account': account}).scalar():
            raise ServiceError('Override not found', 404)
        rows = session.execute(text('''SELECT * FROM public.management_commission_override_history
            WHERE account=:account AND (:before IS NULL OR version < :before)
            ORDER BY version DESC LIMIT 51'''), {'account': account, 'before': before_version}).mappings().all()
        items = []
        for row in rows[:50]:
            item = dict(row)
            item.update(id=str(item['id']), actor_id=str(item['actor_id']) if item['actor_id'] else None,
                        changed_at=item['changed_at'].isoformat(),
                        old_values=_snapshot(item['old_values'], privileged),
                        new_values=_snapshot(item['new_values'], privileged),
                        # Free-text reasons can themselves disclose house allocation values.
                        reason=item['reason'] if privileged else None)
            items.append(item)
        return {'rows': items, 'next_before_version': items[-1]['version'] if len(rows) > 50 else None}

    return read()


def _validate_payload(payload):
    if not isinstance(payload, dict) or set(payload) != {'account', 'advisor', 'allocations', 'expected_version', 'reason'}:
        raise ServiceError('Provide account, advisor, allocations, expected_version and reason only', 400)
    account = _account(payload['account'])
    advisor, reason, version, shares = (payload[key] for key in ('advisor', 'reason', 'expected_version', 'allocations'))
    if not isinstance(advisor, str) or not 1 <= len(advisor.strip()) <= 120:
        raise ServiceError('An advisor is required', 400)
    if not isinstance(reason, str) or not 1 <= len(reason.strip()) <= 1000:
        raise ServiceError('A change reason is required (maximum 1,000 characters)', 400)
    if type(version) is not int or not 0 <= version < 2147483647:
        raise ServiceError('A valid expected version is required', 400)
    if not isinstance(shares, dict) or not 1 <= len(shares) <= 200:
        raise ServiceError('Provide recipient percentages', 400)
    names, total, cleaned = set(), Decimal(0), {}
    for name, value in shares.items():
        if not isinstance(name, str) or name != name.strip() or not 1 <= len(name) <= 120 or name.casefold() in names:
            raise ServiceError('Recipient names must be unique and nonblank', 400)
        if type(value) not in (int, float):
            raise ServiceError('Percentages must be numeric', 400)
        try:
            percentage = Decimal(str(value))
            if not percentage.is_finite() or not 0 <= percentage <= 100 or percentage != percentage.quantize(Decimal('0.000001')):
                raise InvalidOperation
        except InvalidOperation:
            raise ServiceError('Percentages must be between 0 and 100 with at most six decimal places', 400)
        names.add(name.casefold())
        total += percentage
        cleaned[name] = float(percentage)
    if total != 100:
        raise ServiceError('Recipient percentages must total 100%', 400)
    return account, advisor.strip(), cleaned, version, reason.strip()


def save_override(payload):
    user, _ = _principal(write=True)
    account, advisor, shares, version, reason = _validate_payload(payload)

    @db.with_session(max_retries=1)
    def save(session):
        # A transaction-local lock also serializes simultaneous first-time creates.
        session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))'), {'key': 'management_override:' + account})
        current = session.execute(text('SELECT * FROM public.management_commission_overrides WHERE account=:account FOR UPDATE'), {'account': account}).mappings().first()
        if (current['version'] if current else 0) != version:
            raise ServiceError('This override changed in another session. Reload it before saving.', 409, code='override_version_conflict')
        if not current and not session.execute(text('SELECT 1 FROM public.account WHERE ibkr_account_number=:account'), {'account': account}).scalar():
            raise ServiceError('Choose an existing AGM account', 400)
        advisors = set(session.execute(text('SELECT name FROM public.advisor WHERE name IS NOT NULL')).scalars())
        advisors.update(session.execute(text('SELECT DISTINCT advisor FROM public.management_commission_overrides')).scalars())
        recipients = set(advisors)
        recipients.update(session.execute(text('SELECT DISTINCT jsonb_object_keys(allocations) FROM public.management_commission_overrides')).scalars())
        if advisor not in advisors or any(name not in recipients for name in shares):
            raise ServiceError('Choose an advisor and recipients from the available names', 400)
        if current:
            # Zero entries have no economic effect and need not produce a revision.
            active = lambda values: {name: float(value) for name, value in values.items() if value != 0}
            if current['advisor'] == advisor and active(current['allocations']) == active(shares):
                return {'row': _row(current, True), 'changed': False}
        # Actor is always the authenticated AGM identity, never a request field.
        session.execute(text("SELECT set_config('agm.override_actor_id', :actor, true), set_config('agm.override_reason', :reason, true)"),
                        {'actor': str(user['id']), 'reason': reason})
        params = {'account': account, 'advisor': advisor, 'allocations': json.dumps(shares)}
        if current:
            statement = '''UPDATE public.management_commission_overrides SET advisor=:advisor, allocations=CAST(:allocations AS jsonb)
                WHERE account=:account RETURNING *'''
        else:
            statement = '''INSERT INTO public.management_commission_overrides(account, advisor, allocations)
                VALUES (:account, :advisor, CAST(:allocations AS jsonb)) RETURNING *'''
        saved = session.execute(text(statement), params).mappings().one()
        # Database triggers set server time/version and append history in this transaction.
        return {'row': _row(saved, True), 'changed': True}

    return save()
