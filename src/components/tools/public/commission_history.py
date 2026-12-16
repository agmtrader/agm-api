"""Serve the original report contract from sealed Supabase history."""
import hashlib
import json
from calendar import monthrange
from flask import g, has_request_context

from sqlalchemy import text

from src.utils.connectors.supabase import db
from src.utils.exception import ServiceError
from src.components.clients.commission_overrides import HOUSE_VIEWER_EMAILS


def read_commission_history(commission_type):
    if commission_type not in {'brokerage', 'management'}:
        raise ValueError('Unsupported commission history type')

    @db.with_session(commit=False)
    def read(session):
        # One statement gives a consistent header/row snapshot. Return only the
        # historical payload, retaining original worksheet order and JSON types.
        records = session.execute(text('''
            SELECT i.state, i.expected_rows, i.expected_rows_sha256,
                   i.verification->>'rows_sha256' AS verified_sha256,
                   i.verification->>'rows' AS verified_rows,
                   r.source_row_number, r.source_payload_text
            FROM public.commission_history_imports i
            LEFT JOIN public.commission_history_rows r ON r.import_id = i.id
            WHERE i.commission_type = :commission_type
            ORDER BY r.source_row_number
        '''), {'commission_type': commission_type}).mappings().all()

        def unavailable():
            raise ServiceError('Verified commission history is unavailable.', 503,
                               code='commission_history_unavailable')

        if not records:
            unavailable()
        header = records[0]
        if (header['state'] != 'verified' or len(records) != header['expected_rows']
                or str(header['expected_rows']) != header['verified_rows']
                or header['expected_rows_sha256'] != header['verified_sha256']):
            unavailable()
        digest = hashlib.sha256()
        rows = []
        for index, record in enumerate(records):
            payload = record['source_payload_text']
            if record['source_row_number'] != index + 2 or not isinstance(payload, str):
                unavailable()
            if index:
                digest.update(b'\n')
            digest.update(f'{index + 2}\t{payload}'.encode())
            # Flask's existing report response uses numeric JSON, including
            # floating point allocations. Avoid emitting Decimal as JSON strings.
            rows.append(json.loads(payload))
        if digest.hexdigest() != header['expected_rows_sha256']:
            unavailable()
        if commission_type == 'management':
            viewer = getattr(g, 'current_user', {}) if has_request_context() else {}
            can_view_house = str((viewer or {}).get('email') or '').strip().lower() in HOUSE_VIEWER_EMAILS
            posted = session.execute(text('''SELECT id,month_start,revision,lines
                FROM public.commission_posting_batches ORDER BY month_start,revision''')).mappings()
            for batch in posted:
                close_date = batch['month_start'].replace(day=monthrange(batch['month_start'].year,batch['month_start'].month)[1]).isoformat()+'T00:00:00'
                for line in batch['lines']:
                    if line['classification'] == 'House' and not can_view_house:
                        continue
                    rows.append({'Account':line['account'], 'Advisor Name':line['advisor'],
                        'Beneficiary':line['recipient'], 'Beneficiary (Calculated)':line['recipient'],
                        'Amount':float(line['amount']), 'Close Date':close_date, 'EOM':close_date,
                        'Currency':line['currency'], 'Classification':line['classification'],
                        'Posting ID':str(batch['id']), 'Posting revision':batch['revision'],
                        'Notes':'Management commission posting', 'DateTXT':'',
                        'Advisor Name AdCo':'', 'Beneficiary AdCo':''})
        return rows

    return read()
