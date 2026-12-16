"""Read-only monthly management commission previews using current saved splits."""
import calendar
import csv
import hashlib
import io
import re
from collections import defaultdict
from datetime import datetime, date, timedelta
from decimal import Decimal, InvalidOperation, localcontext
from zoneinfo import ZoneInfo

from sqlalchemy import text

from src.components.clients.commission_overrides import _principal, HOUSE_VIEWER_EMAILS, HOUSE_RECIPIENTS
from src.utils.connectors.supabase import db
from src.utils.exception import ServiceError

RESOURCES_FOLDER = '18Gtm0jl1HRfb1B_3iGidp9uPvM5ZYhOF'
SOURCE_NAME = 'ibkr_client_fees.csv'
ARCHIVE_FOLDER = '1OnSEo8B2VUF5u-VkhtzZVIzx6ABe_YB7'
TIMEZONE = ZoneInfo('America/Costa_Rica')


def _date(value):
    token = str(value or '').strip().split(';')[0].split('T')[0].split(' ')[0]
    for pattern in ('%m/%d/%Y', '%Y-%m-%d', '%Y%m%d'):
        try:
            return datetime.strptime(token, pattern).date()
        except ValueError:
            pass
    raise ValueError('Invalid fee date')


def _decimal(value):
    try:
        result = Decimal(str(value).strip())
        if not result.is_finite() or abs(result) > Decimal('1e15') or len(result.as_tuple().digits) > 40 or result.as_tuple().exponent < -18:
            raise InvalidOperation
        return result
    except (InvalidOperation, ValueError):
        raise ValueError('Invalid numeric fee value') from None


def _name(value):
    return ' '.join(str(value).split()).casefold()


def _period(month, today):
    if month is None:
        start = today.replace(day=1)
    else:
        try:
            if not isinstance(month, str) or not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])', month):
                raise ValueError
            start = date.fromisoformat(month + '-01')
        except ValueError:
            raise ServiceError('Choose a report month in YYYY-MM format.', 400) from None
    if start > today:
        raise ServiceError('Future report months are not supported.', 400)
    end = min(today, start.replace(day=calendar.monthrange(start.year, start.month)[1]))
    return start, end


def build_monthly_report(fees, overrides, source, now, privileged, month=None):
    """Keep source signs, currency boundaries and full Decimal precision."""
    with localcontext() as context:
        context.prec = 80
        return _build_monthly_report(fees, overrides, source, now, privileged, month)


def _build_monthly_report(fees, overrides, source, now, privileged, month):
    today = now.astimezone(TIMEZONE).date()
    start, end = _period(month, today)
    period_label = 'Month-to-date preview' if start == today.replace(day=1) else 'Monthly preview using current saved splits'
    amounts, totals, summary = defaultdict(Decimal), {}, {}
    dates, month_dates, invalid = [], [], 0
    fee_rows = 0
    for row in fees:
        if row.get('LevelOfDetail') != 'DETAIL':
            continue
        is_fee = row.get('FeeType', row.get('Fee Type')) == 'Fees'
        try:
            day = _date(row.get('Date'))
        except ValueError:
            if is_fee:
                invalid += 1
            continue
        dates.append(day)
        if not start <= day <= end:
            continue
        month_dates.append(day)
        if not is_fee:
            continue
        try:
            account = str(row.get('ClientAccountID') or '').strip()
            currency = str(row.get('CurrencyPrimary') or '').strip()
            if not re.fullmatch(r'[A-Z][A-Z0-9]{1,31}', account) or not re.fullmatch(r'[A-Z]{3}', currency):
                raise ValueError('Invalid fee account or currency')
            amount = _decimal(row.get('Net'))
        except ValueError:
            invalid += 1
            continue
        amounts[account, currency] += amount
        fee_rows += 1

    rows, issues = [], []
    for (account, currency), amount in sorted(amounts.items()):
        total = totals.setdefault(currency, dict(currency=currency, fees=Decimal(0), own=Decimal(0), referred=Decimal(0), house=Decimal(0), unallocated=Decimal(0)))
        total['fees'] += amount
        override = overrides.get(account)
        reason = None
        if override is None:
            reason = 'Missing override'
        else:
            try:
                allocations = {name: _decimal(value) for name, value in override['allocations'].items()}
                if not str(override['advisor']).strip() or sum(allocations.values()) != 100 or any(not name.strip() or value < 0 or value > 100 for name, value in allocations.items()):
                    raise ValueError('Invalid split')
            except (KeyError, TypeError, ValueError):
                reason = 'Invalid override configuration'
        if reason:
            total['unallocated'] += amount
            issues.append(dict(account=account, currency=currency, reason=reason, **({'fee_amount': str(amount)} if privileged else {})))
            continue
        for recipient, percentage in sorted(allocations.items()):
            if not percentage:
                continue
            kind = 'House' if recipient.strip().upper() in HOUSE_RECIPIENTS else 'Own' if _name(recipient) == _name(override['advisor']) else 'Referred'
            share = amount * percentage / 100
            total[kind.lower()] += share
            if kind == 'House' and not privileged:
                continue
            detail = dict(account=account, advisor=override['advisor'], recipient=recipient, currency=currency,
                          classification=kind, percentage=str(percentage), amount=str(share), override_version=override['version'])
            if privileged:
                detail['fee_amount'] = str(amount)
            rows.append(detail)
            group = summary.setdefault((recipient, currency), dict(recipient=recipient, currency=currency, own=Decimal(0), referred=Decimal(0), house=Decimal(0), total=Decimal(0)))
            group[kind.lower()] += share
            group['total'] += share

    currency_totals = []
    for currency, total in sorted(totals.items()):
        assert total['fees'] == total['own'] + total['referred'] + total['house'] + total['unallocated']
        visible = {key: str(total[key]) for key in ('own', 'referred')}
        visible.update(currency=currency, visible_amount=str(total['own'] + total['referred']))
        if privileged:
            visible.update({key: str(total[key]) for key in ('fees', 'house', 'unallocated')})
        currency_totals.append(visible)
    warnings = []
    if not month_dates:
        warnings.append('The snapshot contains no dated detail for the selected month. Selected-month fee coverage is unavailable; this is not evidence of zero commissions.')
    elif not fee_rows:
        warnings.append('No eligible Fees / DETAIL rows are available for this month in the snapshot.')
    if invalid:
        warnings.append(f'{invalid} fee rows have invalid dates, accounts, currencies or amounts and require source review.')
    if issues:
        warnings.append(f'{len(issues)} account/currency groups could not be allocated. Complete their overrides and generate again.')
    if dates and max(dates) > today:
        warnings.append('Future-dated detail rows were excluded from this preview.')
    return dict(month=start.strftime('%Y-%m'), period_start=start.isoformat(), period_end=end.isoformat(), period_label=period_label,
                generated_at=now.isoformat(), can_view_house=privileged, status=('month_to_date' if start == today.replace(day=1) else 'monthly_preview') if month_dates else 'source_unavailable',
                source={**source, 'latest_detail_date': max(dates).isoformat() if dates else None},
                basis='Current saved overrides at generation time', eligible_fee_rows=fee_rows, invalid_fee_rows=invalid,
                rows=rows, issues=issues, currencies=currency_totals, warnings=warnings,
                summary=[{key: str(value) if isinstance(value, Decimal) else value for key, value in group.items() if privileged or key != 'house'} for _, group in sorted(summary.items())])


def _select_source(drive, start, today):
    """Select one cumulative extract; never concatenate overlapping backups."""
    if start == today.replace(day=1):
        matches = [item for item in drive.get_files_in_folder(RESOURCES_FOLDER, include_report_metadata=True)
                   if item['name'] == SOURCE_NAME]
        provenance = dict(kind='current', extract_start=None, extract_end=None)
    else:
        candidates = []
        following_month = start.replace(day=calendar.monthrange(start.year, start.month)[1]) + timedelta(days=1)
        for item in drive.get_files_in_folder(ARCHIVE_FOLDER, include_report_metadata=True):
            match = re.fullmatch(r'732383_(\d{8})_(\d{8})\.csv', item['name'])
            if not match:
                continue
            try:
                named_start, end = (datetime.strptime(value, '%Y%m%d').date() for value in match.groups())
            except ValueError:
                continue
            # The ETL labels the first extract after rollover with the new
            # month's first day and the previous month's last business day.
            # Its end date identifies the archived month, including that case.
            if end.replace(day=1) == start and named_start in (start, following_month):
                candidates.append((end, item.get('modifiedTime') or '', item))
        if not candidates:
            raise ServiceError(f'No Client Fees archive is available for {start:%Y-%m}.', 503)
        latest = max((end, published) for end, published, _ in candidates)
        matches = [item for end, published, item in candidates if (end, published) == latest]
        provenance = dict(kind='archive', extract_start=start.isoformat(), extract_end=latest[0].isoformat())
    if len(matches) != 1 or (matches[0].get('capabilities') or {}).get('canDownload') is False:
        raise ServiceError('Client Fees source is duplicated, ambiguous or unavailable.', 503)
    return matches[0], provenance


def generate_monthly_report(month=None, session=None):
    user, _ = _principal()
    now = datetime.now(TIMEZONE)
    start, end = _period(month, now.date())
    # Authentication is checked before accessing either financial source.
    from src.utils.connectors.drive import GoogleDrive
    drive = GoogleDrive()
    source, provenance = _select_source(drive, start, now.date())
    raw = drive.download_file(source['id'], parse=False)
    # Avoid combining bytes and publication metadata from different versions.
    after = drive.get_file_info_by_id(source['id'])
    if any(source.get(key) != after.get(key) for key in ('name', 'modifiedTime', 'size')):
        raise ServiceError('Client Fees changed during generation. Generate the report again.', 409)
    try:
        content = raw.decode('utf-8-sig')
    except UnicodeDecodeError:
        content = raw.decode('latin1')
    reader = csv.DictReader(io.StringIO(content))
    fields = set(reader.fieldnames or [])
    if not {'ClientAccountID', 'CurrencyPrimary', 'Date', 'Net', 'LevelOfDetail'} <= fields or not fields.intersection({'FeeType', 'Fee Type'}):
        raise ServiceError('Client Fees snapshot is missing required columns.', 503)

    def configurations(session):
        return {row['account']: dict(row) for row in session.execute(text('SELECT account, advisor, allocations, version FROM public.management_commission_overrides ORDER BY account')).mappings()}

    privileged = str(user.get('email') or '').strip().lower() in HOUSE_VIEWER_EMAILS
    metadata = dict(name=source['name'], query='732383', modified_at=source.get('modifiedTime'), version=source.get('version'), sha256=hashlib.sha256(raw).hexdigest(), **provenance)
    overrides = configurations(session) if session is not None else db.with_session(commit=False)(configurations)()
    report = build_monthly_report(list(reader), overrides, metadata, now, privileged, month)
    if provenance['extract_end'] and date.fromisoformat(provenance['extract_end']) < end:
        report['warnings'].insert(0, f"The latest archived extract ends {provenance['extract_end']}, before the selected month ends. This preview may not cover the entire month.")
    return report
