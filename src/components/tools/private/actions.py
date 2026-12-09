
from datetime import date, datetime
from hashlib import sha256
import re
from src.utils.exception import ServiceError, ensure_error_id, handle_exception, log_service_error, wrap_unhandled_exception
from src.components.tools.public.reporting import (
    get_nav_report,
    get_clients_report,
    get_ofac_sdn_list,
    get_uk_sanctions_list,
    get_un_sanctions_list,
    compare_all_sanctions_today_vs_yesterday,
)
from src.components.clients.contacts import create_contact_screenings_batch_from_contact_ids
from src.utils.connectors.supabase import db
import pandas as pd
from src.utils.logger import logger
from src.utils.error_diagnostics import safe_alias_response
from src.utils.account_alias import ACCOUNT_ALIAS_MAX_LENGTH
from src.utils.connectors.gmail import GmailConnector


# Client subaccount under a master account outside AGM's API credentials.
DAILY_ALIAS_ACCOUNT_EXCLUSIONS = frozenset({'U27090911'})


# Explicit funding-reminder opt-outs requested by clients or the AGM owner.
# Keep matching case-insensitive and whitespace-tolerant because contact data
# can come from manually maintained reporting exports.
UNFUNDED_EMAIL_EXCLUSIONS = frozenset({
    'ramirezfumero1995@gmail.com',
    'andrealeon.aluz@gmail.com',
    'paulbernavidesr@gmail.com',
    'esquivelyrodriguez358@gmail.com',
})

# Additional owner-requested opt-outs use normalized email digests so newly
# excluded recipient addresses do not need to be published in this repository.
UNFUNDED_EMAIL_EXCLUSION_HASHES = frozenset({
    '11e01a0f420ee9d64cbea1b11be06730c85160e56ac921f9434a4ffdd3bcaf73',
})

# Accounts that must never receive an unfunded funding reminder. The accounts
# initial exclusions were marked red in the 2026-09-22 candidate review
# workbook. U26450466 and U26540841 were added by request on 2026-10-01.
# All are excluded even when their NAV is zero or missing.
UNFUNDED_ACCOUNT_EXCLUSIONS = frozenset({
    'U24289762',
    'U26306704',
    'U2421560',
    'U27640959',
    'U8458872',
    'U20351921',
    'U20405882',
    'U20613112',
    'U22335324',
    'U7115856',
    'U11438607',
    'U12443091',
    'U19565575',
    'U2580655',
    'U6170355',
    'U26450466',
    'U26540841',
    'U27090911',
})

# Accounts page rounds NAV to whole currency units. Treat values below half a
# unit (including tiny negative fee balances) as displayed zero as well.
NAV_ZERO_DISPLAY_THRESHOLD = 0.5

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
    """
    Cross-references the same NAV report used by the Accounts page with the
    accounts table to find accounts that have zero NAV (not funded).
    """
    from src.components.clients.accounts import read_accounts
    from src.components.clients.accounts import read_account_contacts
    from src.components.clients.contacts import read_contacts
    from src.components.clients.advisors import read_advisors
    from src.components.clients.accounts import send_funding_notification_email

    # Base data
    nav_data = get_nav_report()
    accounts_data = read_accounts({})
    account_contacts_data = read_account_contacts({})

    # Extract clients report for account status and date opened information
    clients_data = get_clients_report()

    # Extract contacts and advisors data to get email addresses
    contacts_data = read_contacts({})
    advisors_data = read_advisors({})
    
    nav_df = pd.DataFrame(nav_data)
    accounts_df = pd.DataFrame(accounts_data)
    account_contacts_df = pd.DataFrame(account_contacts_data)
    clients_df = pd.DataFrame(clients_data)
    contacts_df = pd.DataFrame(contacts_data)
    advisors_df = pd.DataFrame(advisors_data)

    # Applications without an IBKR account number cannot be evaluated against
    # NAV or IBKR account equity and must not enter the unfunded-email batch.
    account_numbers = accounts_df['ibkr_account_number'].astype('string').str.strip()
    has_ibkr_account_number = (
        account_numbers.notna()
        & account_numbers.ne('')
        & account_numbers.ne('-')
    )
    accounts_df = accounts_df.loc[has_ibkr_account_number].copy()

    nav_totals = pd.to_numeric(nav_df['Total'], errors='coerce')
    no_nav_df = nav_df[nav_totals < NAV_ZERO_DISPLAY_THRESHOLD]

    nav_account_ids = set(nav_df['ClientAccountID'].dropna().astype(str).str.strip())
    nav_zero_account_ids = set(no_nav_df['ClientAccountID'].dropna().astype(str).str.strip())
    accounts_missing_nav = set(
        accounts_df['ibkr_account_number'].dropna().astype(str).str.strip()
    ) - nav_account_ids
    unfunded_candidate_ids = accounts_missing_nav | nav_zero_account_ids

    account_numbers = accounts_df['ibkr_account_number'].astype('string').str.strip()
    total_accounts = accounts_df.loc[account_numbers.isin(unfunded_candidate_ids)].copy()
    total_accounts = total_accounts.loc[
        ~account_numbers.loc[total_accounts.index].isin(UNFUNDED_ACCOUNT_EXCLUSIONS)
    ]

    # Filter for only accounts that have Status Open in clients
    open_status = (
        clients_df['Status']
        .astype('string')
        .str.strip()
        .str.casefold()
        .eq('open')
    )
    clients_with_open_status = clients_df.loc[open_status].copy()
    open_account_ids = (
        clients_with_open_status['Account ID']
        .astype('string')
        .str.strip()
    )
    total_accounts = total_accounts[
        total_accounts['ibkr_account_number'].isin(open_account_ids)
    ]

    # Parse date opened to enrich email context fields
    clients_df['Date Opened'] = pd.to_datetime(clients_df['Date Opened'], errors='coerce')

    # Merge Date Opened into total_accounts
    total_accounts = total_accounts.merge(clients_df[['Account ID', 'Date Opened']], left_on='ibkr_account_number', right_on='Account ID', how='left')

    today = pd.Timestamp.now().normalize()
    total_accounts['business_days_since_date_opened'] = total_accounts['Date Opened'].apply(
        lambda date_opened: pd.NA
        if pd.isna(date_opened)
        else max(0, len(pd.bdate_range(start=date_opened.normalize(), end=today)) - 1)
    )
    total_accounts['notice_number'] = total_accounts['business_days_since_date_opened'].apply(
        lambda business_days: pd.NA
        if pd.isna(business_days)
        else max(1, int((business_days + 4) // 5))
    )

    if 'contact_id' not in total_accounts.columns:
        latest_account_contacts_df = pd.DataFrame(columns=['account_id', 'contact_id'])
        if not account_contacts_df.empty:
            sortable_account_contacts_df = account_contacts_df.copy()
            sortable_account_contacts_df['_sort_key'] = sortable_account_contacts_df.apply(
                lambda row: str(row.get('updated') or row.get('created') or ''),
                axis=1,
            )
            latest_account_contacts_df = (
                sortable_account_contacts_df
                .sort_values('_sort_key', ascending=False)
                .drop_duplicates(subset=['account_id'], keep='first')[['account_id', 'contact_id']]
            )

        total_accounts = total_accounts.merge(
            latest_account_contacts_df,
            left_on='id',
            right_on='account_id',
            how='left'
        )

    advisor_emails_df = advisors_df[['code', 'contact_id']].merge(
        contacts_df[['id', 'email']],
        left_on='contact_id',
        right_on='id',
        how='left'
    ).rename(columns={'email': 'advisor_email'})

    total_accounts = total_accounts.merge(
        advisor_emails_df[['code', 'advisor_email']],
        left_on='advisor_code',
        right_on='code',
        how='left'
    )

    contacts_to_email = total_accounts.merge(contacts_df, left_on='contact_id', right_on='id', how='left')
    # A missing selected-holder email must not hide the other linked holder.
    # Resolve the second holder by stored application identity, never any linked contact.
    valid_email = lambda value: isinstance(value, str) and bool(re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+', value.strip()))
    for index, recipient in contacts_to_email.iterrows():
        if recipient['ibkr_account_number'] != 'U28420921' or valid_email(recipient.get('email')):
            continue
        joint_accounts = [a for a in accounts_data if a.get('ibkr_account_number') == 'U28420921']
        if len(joint_accounts) != 1:
            continue
        joint_account = joint_accounts[0]
        application = joint_account.get('application_json') or {}
        joint = (application.get('customer') or {}).get('jointHolders') or {}
        holders = joint.get('secondHolderDetails') or []
        if not isinstance(holders, list) or len(holders) != 1 or not isinstance(holders[0], dict):
            continue
        holder = holders[0]
        external_id = str(holder.get('externalId') or '').strip()
        entity_id = holder.get('entityId')
        linked_ids = {link.get('contact_id') for link in account_contacts_data
            if link.get('account_id') == joint_account['id'] and (
                (external_id and str(link.get('external_id') or '').strip() == external_id)
                or (entity_id is not None and str(link.get('entity_id')) == str(entity_id)))}
        alternatives = [c for c in contacts_data if c.get('id') in linked_ids and valid_email(c.get('email'))]
        # Do not guess if more than one alternative recipient is present.
        if len(alternatives) == 1:
            contacts_to_email.at[index, 'email'] = alternatives[0]['email'].strip()
            contacts_to_email.at[index, 'name'] = alternatives[0].get('name')
    contacts_to_email = contacts_to_email[['ibkr_account_number', 'email', 'name', 'advisor_email', 'business_days_since_date_opened', 'notice_number']]

    with_client_email = int(contacts_to_email['email'].map(lambda value: isinstance(value, str) and bool(value.strip())).sum())
    without_client_email = int(contacts_to_email['email'].map(lambda value: not isinstance(value, str) or not value.strip()).sum())
    logger.info(
        f"Prepared unfunded email batch: candidates={len(contacts_to_email)}, "
        f"with_client_email={with_client_email}, without_client_email={without_client_email}"
    )

    def _normalized_email(value):
        return value.strip().lower() if isinstance(value, str) else ''

    # Pandas missing values must become JSON null, including skipped contacts.
    recipients = contacts_to_email.astype(object).where(pd.notna(contacts_to_email), None).to_dict(orient='records')
    summary = {'total': len(recipients), 'sent': 0, 'failed': 0, 'skipped': 0}
    for contact in recipients:
        client_email = contact.get('email')
        normalized_email = _normalized_email(client_email)
        if (normalized_email in UNFUNDED_EMAIL_EXCLUSIONS
                or sha256(normalized_email.encode('utf-8')).hexdigest() in UNFUNDED_EMAIL_EXCLUSION_HASHES):
            contact.update(status='skipped', reason='Explicit email exclusion')
            summary['skipped'] += 1
            logger.info("Skipping unfunded email (explicit exclusion): account=%r" % contact.get('ibkr_account_number'))
            continue
        if not isinstance(client_email, str) or not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+', client_email.strip()):
            contact.update(status='skipped', reason='Missing or invalid client email')
            summary['skipped'] += 1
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
        if pd.isna(advisor_email) or not isinstance(advisor_email, str) or not advisor_email.strip():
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
