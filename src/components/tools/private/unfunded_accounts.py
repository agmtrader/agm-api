"""Shared account selection and recipient eligibility for funding reminders."""

from hashlib import sha256
from math import isfinite
import re

import pandas as pd

from src.components.tools.public.reporting import get_clients_report, get_ibkr_details, get_nav_report
from src.utils.exception import ServiceError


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
EMAIL_EXCLUSION_REASON = 'Explicit email exclusion'
UNAVAILABLE_BALANCE_REASON = 'Balance unavailable'


def _valid_email(value):
    return isinstance(value, str) and bool(re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+', value.strip()))


def funding_reminder_skip_reason(email):
    normalized_email = email.strip().lower() if isinstance(email, str) else ''
    if (normalized_email in UNFUNDED_EMAIL_EXCLUSIONS
            or sha256(normalized_email.encode('utf-8')).hexdigest() in UNFUNDED_EMAIL_EXCLUSION_HASHES):
        return EMAIL_EXCLUSION_REASON
    if not _valid_email(email):
        return 'Missing or invalid client email'
    return None


EMAIL_RECIPIENT_FIELDS = [
    'ibkr_account_number', 'email', 'name', 'advisor_email',
    'business_days_since_date_opened', 'notice_number',
]


def prepare_unfunded_recipients():
    """Build the email batch and review context from the same read-only sources."""
    from src.components.clients.accounts import read_account_contacts, read_accounts
    from src.components.clients.contacts import read_contacts
    from src.components.clients.advisors import read_advisors

    # Base data
    nav_data = get_nav_report()
    accounts_data = read_accounts({})
    account_contacts_data = read_account_contacts({})

    # The Clients report defines the client population and supplies opening dates.
    # IBKR Details supplies the account status.
    clients_data = get_clients_report()

    # Extract contacts and advisors data to get email addresses
    contacts_data = read_contacts({})
    advisors_data = read_advisors({})

    nav_df = pd.DataFrame(nav_data)
    accounts_df = pd.DataFrame(accounts_data).rename(columns={'id': 'internal_account_id'})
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
    qualifying_nav = nav_df.loc[nav_totals.gt(float('-inf')) & nav_totals.lt(NAV_ZERO_DISPLAY_THRESHOLD), ['ClientAccountID']].copy()
    qualifying_nav['nav'] = nav_totals.loc[qualifying_nav.index]
    qualifying_nav['ClientAccountID'] = qualifying_nav['ClientAccountID'].astype('string').str.strip()
    nav_by_account = qualifying_nav.groupby('ClientAccountID')['nav'].min()

    nav_account_ids = set(nav_df['ClientAccountID'].dropna().astype(str).str.strip())
    nav_zero_account_ids = set(nav_by_account.index)
    accounts_missing_nav = set(
        accounts_df['ibkr_account_number'].dropna().astype(str).str.strip()
    ) - nav_account_ids
    unfunded_candidate_ids = accounts_missing_nav | nav_zero_account_ids

    account_numbers = accounts_df['ibkr_account_number'].astype('string').str.strip()
    total_accounts = accounts_df.loc[account_numbers.isin(unfunded_candidate_ids)].copy()
    total_accounts = total_accounts.loc[
        ~account_numbers.loc[total_accounts.index].isin(UNFUNDED_ACCOUNT_EXCLUSIONS)
    ]

    fresh_details = _fresh_open_details_by_account(get_ibkr_details())
    client_account_ids = clients_df['Account ID'].astype('string').str.strip()
    total_accounts = total_accounts[
        total_accounts['ibkr_account_number'].isin(fresh_details.keys() & set(client_account_ids))
    ].copy()
    total_accounts['reported_nav'] = total_accounts['ibkr_account_number'].map(nav_by_account)

    fallback_equity = {
        number: _saved_equity(account, refresh)
        for number, (account, refresh) in fresh_details.items()
        if number in accounts_missing_nav
    }
    total_accounts['ibkr_equity'] = total_accounts['ibkr_account_number'].map(fallback_equity)
    funded_by_equity = {
        number for number, equity in fallback_equity.items()
        if equity is not None and equity['value'] >= NAV_ZERO_DISPLAY_THRESHOLD
    }
    total_accounts = total_accounts.loc[
        ~total_accounts['ibkr_account_number'].isin(funded_by_equity)
    ]

    # Parse date opened to enrich email context fields
    clients_df['Account ID'] = client_account_ids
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
            left_on='internal_account_id',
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

    contacts_to_email = total_accounts.merge(
        contacts_df[['id', 'name', 'email']], left_on='contact_id', right_on='id', how='left'
    )
    # A missing selected-holder email must not hide the other linked holder.
    # Resolve the second holder by stored application identity, never any linked contact.
    for index, recipient in contacts_to_email.iterrows():
        if recipient['ibkr_account_number'] != 'U28420921' or _valid_email(recipient.get('email')):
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
        alternatives = [c for c in contacts_data if c.get('id') in linked_ids and _valid_email(c.get('email'))]
        # Do not guess if more than one alternative recipient is present.
        if len(alternatives) == 1:
            contacts_to_email.at[index, 'email'] = alternatives[0]['email'].strip()
            contacts_to_email.at[index, 'name'] = alternatives[0].get('name')

    contacts_to_email['date_opened'] = contacts_to_email['Date Opened'].dt.strftime('%Y-%m-%d')
    columns = EMAIL_RECIPIENT_FIELDS + ['internal_account_id', 'reported_nav', 'ibkr_equity', 'date_opened']
    projected = contacts_to_email[columns]
    rows = projected.astype(object).where(pd.notna(projected), None).to_dict(orient='records')
    for row in rows:
        row['ibkr_status'] = 'Open'
        row['skip_reason'] = funding_reminder_skip_reason(row['email'])
        if row['reported_nav'] is None and row['ibkr_equity'] is None:
            row['skip_reason'] = row['skip_reason'] or UNAVAILABLE_BALANCE_REASON
    return rows


def _fresh_open_details_by_account(details):
    if not isinstance(details, list) or not details:
        raise ServiceError('IBKR account details are unavailable for funding reminders', 503)

    open_details = {}
    seen = set()
    for row in details:
        if not isinstance(row, dict):
            continue
        snapshots = row.get('ibkrdetails')
        if not isinstance(snapshots, list):
            snapshots = [row]
        for snapshot in snapshots:
            if not isinstance(snapshot, dict):
                continue
            account = snapshot.get('account')
            if not isinstance(account, dict):
                continue
            number = str(account.get('accountId') or '').strip()
            if not number:
                continue
            if number in seen:
                open_details.pop(number, None)
                continue
            seen.add(number)
            refresh = snapshot.get('_agm_refresh') or row.get('_agm_refresh')
            if not isinstance(refresh, dict) or refresh.get('status') != 'fresh':
                continue
            if str(account.get('clearingStatus') or '').strip().upper() == 'O':
                open_details[number] = account, refresh
    if not open_details:
        raise ServiceError('No fresh open IBKR account details for funding reminders', 503)
    return open_details


def _saved_equity(account, refresh):
    raw_equity = account.get('equity')
    if isinstance(raw_equity, bool):
        return None
    try:
        value = float(raw_equity)
    except (TypeError, ValueError):
        return None
    if not isfinite(value):
        return None
    return {
        'value': value,
        'currency': account.get('baseCurrency'),
        'as_of': refresh.get('last_success_at'),
    }


def get_unfunded_accounts_review():
    return {'rows': prepare_unfunded_recipients()}
