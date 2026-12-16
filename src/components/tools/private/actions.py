
from datetime import date, datetime
import re
from src.utils.exception import ServiceError, ensure_error_id, handle_exception, log_service_error, wrap_unhandled_exception
from src.components.tools.public.reporting import (
    get_clients_report,
    get_ofac_sdn_list,
    get_uk_sanctions_list,
    get_un_sanctions_list,
    compare_all_sanctions_today_vs_yesterday,
)
from src.components.clients.contacts import create_contact_screenings_batch_from_contact_ids
from src.components.tools.private.unfunded_accounts import (
    EMAIL_EXCLUSION_REASON,
    EMAIL_RECIPIENT_FIELDS,
    funding_reminder_skip_reason,
    prepare_unfunded_recipients,
)
from src.utils.connectors.supabase import db
from src.utils.logger import logger
from src.utils.error_diagnostics import safe_alias_response
from src.utils.account_alias import ACCOUNT_ALIAS_MAX_LENGTH
from src.utils.connectors.gmail import GmailConnector


# Client subaccount under a master account outside AGM's API credentials.
DAILY_ALIAS_ACCOUNT_EXCLUSIONS = frozenset({'U27090911'})


def _screen_created_date(value):
    try:
        return datetime.strptime(str(value), '%Y%m%d%H%M%S').date()
    except (TypeError, ValueError):
        return None


def _compact_sanctions_comparison(comparison: dict) -> dict:
    """Expose only comparison flags and numeric deltas in API responses."""
    compact = {
        'all_available': bool(comparison.get('all_available')),
        'all_same': bool(comparison.get('all_same')),
        'lists': {},
    }
    for list_name in ('ofac', 'uk', 'un'):
        change_summary = comparison.get(list_name, {}).get('change_summary') or {}
        compact['lists'][list_name] = {
            'added_count': change_summary.get('added_count', 0),
            'removed_count': change_summary.get('removed_count', 0),
        }
    return compact


def _has_confirmed_sanctions_delta(comparison: dict) -> bool:
    """Return true only when a complete list pair proves additions/removals."""
    for list_name in ('ofac', 'uk', 'un'):
        change_summary = comparison.get(list_name, {}).get('change_summary') or {}
        if (change_summary.get('added_count') or 0) > 0 or (change_summary.get('removed_count') or 0) > 0:
            return True
    return False

@handle_exception
def run_screenings(apply_screenings: bool = True) -> dict:
    """Screen every contact linked to an account using one loaded set of lists."""
    comparison = compare_all_sanctions_today_vs_yesterday() or {}
    compact_comparison = _compact_sanctions_comparison(comparison)
    has_delta = _has_confirmed_sanctions_delta(comparison)
    if comparison.get('all_available') and comparison.get('all_same'):
        return {
            'apply_screenings': apply_screenings,
            'status': 'skipped',
            'screening_errors_count': 0,
            'screenings_skipped': True,
            'skip_reason': 'OFAC, UK, and UN sanctions lists unchanged vs yesterday',
            'sanctions_comparison': compact_comparison,
            'contacts_targeted': 0,
            'screenings_executed': 0,
            'screening_errors': [],
        }
    if not has_delta:
        unavailable = [
            name.upper()
            for name in ('ofac', 'uk', 'un')
            if not comparison.get(name, {}).get('both_available')
        ]
        reason = 'No confirmed sanctions-list delta; screening skipped'
        if unavailable:
            reason += f" (comparison unavailable for: {', '.join(unavailable)})"
        return {
            'apply_screenings': apply_screenings,
            'status': 'skipped',
            'screening_errors_count': 0,
            'screenings_skipped': True,
            'skip_reason': reason,
            'sanctions_comparison': compact_comparison,
            'contacts_targeted': 0,
            'screenings_executed': 0,
            'screening_errors': [],
        }

    sanctions_lists = (
        get_ofac_sdn_list() or [],
        get_uk_sanctions_list() or [],
        get_un_sanctions_list() or [],
    )
    links = db.read(table='account_contact', query={}) or []
    screenings = db.read(table='contact_screening', query={}) or []
    today = date.today()
    screened_today = {
        row.get('contact_id')
        for row in screenings
        if row.get('contact_id')
        and _screen_created_date(row.get('created')) == today
    }
    contact_ids = list(dict.fromkeys(
        link.get('contact_id') for link in links
        if link.get('account_id') and link.get('contact_id')
    ))
    result = {
        'apply_screenings': apply_screenings,
        'screenings_skipped': False,
        'sanctions_comparison': compact_comparison,
        'contacts_targeted': len(contact_ids),
        'screenings_executed': 0,
        'screening_errors': [],
    }
    contact_ids = [contact_id for contact_id in contact_ids if contact_id not in screened_today]
    result['contacts_targeted'] = len(contact_ids)
    result['total_screenings_planned'] = len(contact_ids)
    historical_ids = {row.get('contact_id') for row in screenings if row.get('contact_id')}
    account_contacts = {}
    for link in links:
        if link.get('account_id') and link.get('contact_id'):
            account_contacts.setdefault(link['account_id'], set()).add(link['contact_id'])
    targets = set(contact_ids)
    result['contacts_with_no_screenings'] = len(targets - historical_ids)
    relevant = [ids for ids in account_contacts.values() if ids & targets]
    result['accounts_targeted'] = len(relevant)
    result['accounts_with_no_screenings_at_all'] = sum(not ids & historical_ids for ids in relevant)
    result['accounts_with_some_contacts_no_screenings'] = sum(bool(ids & historical_ids) and bool(ids - historical_ids) for ids in relevant)
    result['screening_errors_count'] = 0
    result['status'] = 'success'
    if not contact_ids:
        result.update(status='skipped', screenings_skipped=True, skip_reason='All linked contacts already screened today')
        return result
    if not apply_screenings:
        result['status'] = 'preview'
        return result

    batch_result = create_contact_screenings_batch_from_contact_ids(
        contact_ids=contact_ids,
        sanctions_lists=sanctions_lists,
    )
    result['screenings_executed'] = batch_result.get('inserted', 0)
    result['screening_errors'] = batch_result.get('screening_errors', [])
    result['screening_error_contact_ids'] = batch_result.get('screening_error_contact_ids', [])
    result['screening_errors_count'] = len(result['screening_errors'])
    result.update(batch_result.get('match_summary', {}))
    if result['screening_errors_count'] or result['screenings_executed'] != len(contact_ids):
        result['status'] = 'partial' if result['screenings_executed'] else 'failed'
    return result

@handle_exception
def send_unfunded_emails():
    """Send funding reminders to eligible recipients in the shared batch."""
    from src.components.clients.accounts import send_funding_notification_email

    recipients = [
        {field: row[field] for field in EMAIL_RECIPIENT_FIELDS}
        for row in prepare_unfunded_recipients()
    ]
    with_client_email = sum(
        isinstance(contact['email'], str) and bool(contact['email'].strip())
        for contact in recipients
    )
    logger.info(
        f"Prepared unfunded email batch: candidates={len(recipients)}, "
        f"with_client_email={with_client_email}, without_client_email={len(recipients) - with_client_email}"
    )

    summary = {'total': len(recipients), 'sent': 0, 'failed': 0, 'skipped': 0}
    for contact in recipients:
        client_email = contact.get('email')
        skip_reason = funding_reminder_skip_reason(client_email)
        if skip_reason:
            contact.update(status='skipped', reason=skip_reason)
            summary['skipped'] += 1
            if skip_reason == EMAIL_EXCLUSION_REASON:
                logger.info("Skipping unfunded email (explicit exclusion): account=%r" % contact.get('ibkr_account_number'))
                continue
            logger.info(
                "Skipping unfunded email (invalid client email): account=%r client=%r email=%r "
                "advisor_email=%r business_days_since_opened=%r notice_number=%r" % (
                    contact.get('ibkr_account_number'), contact.get('name'), client_email,
                    contact.get('advisor_email'), contact.get('business_days_since_date_opened'),
                    contact.get('notice_number'),
                )
            )
            continue

        advisor_email = contact.get('advisor_email')
        if not isinstance(advisor_email, str) or not advisor_email.strip():
            advisor_email = ''
        else:
            advisor_email = advisor_email.strip()
        contact['email'] = client_email.strip()
        contact['advisor_email'] = advisor_email

        log_context = (
            "account=%r client=%r email=%r advisor_email=%r "
            "business_days_since_opened=%r notice_number=%r"
        )
        log_values = (
            contact.get('ibkr_account_number'), contact.get('name'), client_email.strip(),
            advisor_email, contact.get('business_days_since_date_opened'), contact.get('notice_number'),
        )
        logger.info("Sending unfunded email: " + (log_context % log_values))
        try:
            message_id = send_funding_notification_email(
                content={},
                client_email=client_email.strip(),
                lang='es',
                cc=advisor_email,
                days_since_opened=contact['business_days_since_date_opened'],
                notice_number=contact['notice_number']
            )
        except Exception as exc:
            # This batch owns handled recipient failures; nested components do
            # not report them. Continue without retrying an uncertain send.
            err = exc if isinstance(exc, ServiceError) else wrap_unhandled_exception(exc, 'send_unfunded_emails')
            log_service_error(err, 'send_unfunded_emails_recipient')
            contact.update(
                status='failed', error=str(err), error_id=ensure_error_id(err),
                error_code=err.code, error_status=err.status_code,
                delivery_status='unknown',
                reason='Send did not complete; verify delivery before retrying',
            )
            summary['failed'] += 1
            logger.warning("Unfunded email failed: " + (log_context % log_values))
            continue
        contact.update(status='sent', message_id=message_id)
        summary['sent'] += 1
        logger.info("Unfunded email sent successfully: " + (log_context % log_values))

    status = 'success'
    if summary['failed']:
        status = 'partial' if summary['sent'] else 'failed'
    logger.info("Completed unfunded email batch: status=%s summary=%s" % (status, summary))
    return {'status': status, 'summary': summary, 'recipients': recipients}
    
@handle_exception
def update_account_aliases():
    """Update aliases missing from both fresh account details and the Clients report."""
    from collections import Counter
    from src.components.tools.public.reporting import get_ibkr_details
    from src.components.clients.accounts import read_accounts, update_account_alias

    accounts = read_accounts({}, view='list')
    details = get_ibkr_details()
    if not isinstance(accounts, list) or not isinstance(details, list):
        raise ValueError('Invalid accounts or account-details population')

    by_number = {}
    for row in details:
        if not isinstance(row, dict):
            raise ValueError('Invalid account-details record')
        entries = row.get('ibkrdetails') if isinstance(row.get('ibkrdetails'), list) else [row]
        for detail in entries:
            if not isinstance(detail, dict) or not isinstance(detail.get('account'), dict):
                raise ValueError('Invalid account-details record')
            number = str(detail['account'].get('accountId') or '').strip().upper()
            if number:
                by_number.setdefault(number, []).append(detail)
    numbers = Counter(str(row.get('ibkr_account_number') or '').strip().upper() for row in accounts)
    pending_accounts = []
    skipped_accounts = []
    for row in accounts:
        number = str(row.get('ibkr_account_number') or '').strip().upper()
        if not number:
            continue
        matches = by_number.get(number, [])
        detail = matches[0] if len(matches) == 1 else None
        source = detail.get('account', {}) if detail else {}
        alias = source.get('accountAlias')
        status = re.sub(r'[^a-z]+', ' ', str(source.get('clearingStatusDescription') or '').lower()).strip()
        reason = None
        if numbers[number] != 1 or not detail:
            reason = 'Missing or ambiguous account details or internal account'
        elif (detail.get('_agm_refresh') or {}).get('status') != 'fresh':
            reason = 'Account details are stale or unavailable'
        elif alias is not None and not isinstance(alias, str):
            reason = 'Invalid alias value'
        elif isinstance(alias, str) and alias.strip() not in ('', '-'):
            continue
        elif not status:
            reason = 'Missing account status'
        elif number in DAILY_ALIAS_ACCOUNT_EXCLUSIONS or status in ('rejected', 'closed', 'funded pending'):
            continue
        if reason:
            skipped_accounts.append({'account_id': number, 'reason': reason})
            continue
        pending_accounts.append({'account_id': number, 'title': source.get('accountTitle'),
                                 'old_alias': alias, 'master_account': row.get('master_account')})

    # An omitted account-details alias can still exist in the Clients report.
    # Require one matching Clients row before treating its alias as missing;
    # absent or ambiguous rows cannot establish that an update is needed.
    clients = get_clients_report() if pending_accounts else []
    if not isinstance(clients, list) or any(not isinstance(row, dict) for row in clients):
        raise ValueError('Invalid Clients report population')
    clients_by_number = {}
    for row in clients:
        number = str(row.get('Account ID') or '').strip().upper()
        if number:
            clients_by_number.setdefault(number, []).append(row)

    confirmed_pending = []
    for account in pending_accounts:
        matches = clients_by_number.get(account['account_id'], [])
        client_alias = matches[0].get('Alias') if len(matches) == 1 else None
        if len(matches) != 1:
            reason = 'Missing or ambiguous account in Clients report'
        elif client_alias is not None and not isinstance(client_alias, str):
            reason = 'Invalid alias value in Clients report'
        elif isinstance(client_alias, str) and client_alias.strip() not in ('', '-'):
            reason = 'Alias already present in Clients report'
        else:
            confirmed_pending.append(account)
            continue
        skipped_accounts.append({'account_id': account['account_id'], 'reason': reason})
    pending_accounts = confirmed_pending

    updated_accounts = []
    failed_accounts = []
    for account in pending_accounts:
        account_id = account['account_id']
        title = str(account.get('title') or '').strip()
        old_alias = account.get('old_alias')
        master_account = str(account.get('master_account') or '').strip().upper()

        if not title or master_account not in ('I6413690', 'F10740574'):
            skipped_accounts.append({
                'account_id': account_id or None,
                'old_alias': old_alias,
                'master_account': master_account,
                'reason': 'Missing title or unsupported master account'
            })
            logger.warning(f"Skipping alias update for account_id={account_id!r} title={title!r}")
            continue

        new_alias = f"{account_id} {title}"
        if len(new_alias) > ACCOUNT_ALIAS_MAX_LENGTH:
            skipped_accounts.append({
                'account_id': account_id,
                'old_alias': old_alias,
                'master_account': master_account,
                'reason': f'Generated alias exceeds {ACCOUNT_ALIAS_MAX_LENGTH} characters; enter a shorter alias manually',
            })
            continue
        try:
            ibkr_response = update_account_alias(
                account_id=account_id,
                new_alias=new_alias,
                master_account=master_account
            )
            updated_accounts.append({
                'account_id': account_id,
                'old_alias': old_alias,
                'new_alias': new_alias,
                'master_account': master_account,
                'ibkr_response': {'http_status': 200, 'body': safe_alias_response(ibkr_response)},
            })
            logger.success(f"Updated alias for {account_id}: {old_alias} -> {new_alias}")
        except Exception as e:
            failed_account = {
                'account_id': account_id,
                'old_alias': old_alias,
                'new_alias': new_alias,
                'master_account': master_account,
                'error': str(e)
            }
            if isinstance(e, ServiceError):
                failed_account['error_code'] = e.code
                failed_account['error_details'] = e.details
                if 'ibkr_alias_response' in e.details:
                    failed_account['ibkr_response'] = e.details['ibkr_alias_response']
            failed_accounts.append(failed_account)
            if isinstance(e, ServiceError):
                if e.status_code < 500:
                    logger.warning(f"Alias update rejected for {account_id}: {e}")
                else:
                    log_service_error(e, 'update_pending_alias')
            else:
                logger.exception(f"Failed to update alias for {account_id}: {e}")

    result = {
        'pending': len(pending_accounts),
        'updated': len(updated_accounts),
        'failed': len(failed_accounts),
        'skipped': len(skipped_accounts),
        'accounts': updated_accounts,
        'failed_accounts': failed_accounts,
        'skipped_accounts': skipped_accounts
    }

    # Per-account errors are already logged and included in the result. The
    # batch completed after attempting every eligible account.
    return result

@handle_exception
def send_compliance_manual_update_email(content=None):
    """Notify compliance reviewers and optionally link the related pull request."""
    content = content if isinstance(content, dict) else {}
    allowed = {"pr_url", "pr_title", "commit_sha", "repository"}
    content = {key: value for key, value in content.items() if key in allowed and value}

    gmail = GmailConnector()
    message = gmail.send_email(
        content,
        "aa@agmtechnology.com,cr@agmtechnology.com,hc@agmtechnology.com,as@agmtechnology.com",
        'Compliance Manual Update Requires Review',
        'compliance_manual_update',
        bcc='',
        cc='',
    )
    return {
        "status": "sent",
        "recipient": "aa@agmtechnology.com,cr@agmtechnology.com,hc@agmtechnology.com,as@agmtechnology.com",
        "message": message,
    }
