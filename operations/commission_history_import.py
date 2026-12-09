"""Prepare/reconcile the authorized historical copy; never writes Drive or DB.

Run from agm-api using ``python -B -m operations.commission_history_import --help``.
SQL printed by this operation is reviewed/executed through the Supabase connector.
It does not import the Flask app or change the live reporting data source.
"""
import argparse
import hashlib
import io
import json
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal, localcontext
from pathlib import Path


SOURCES = {
    'brokerage': ('1s1s6p0tcr3uw-AyHoVO68wDne586ukkY', 'brokerage'),
    'management': ('1J4M5ppbt0CZzgQ88woKmuoRunLxgdQ-I', 'management commissions'),
}


def canonical(value):
    """Stable JSON retaining JSON numbers as exact decimals, not binary floats."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError('Nonfinite source number')
        return str(value)
    if isinstance(value, dict):
        return '{' + ','.join(json.dumps(k, ensure_ascii=False) + ':' + canonical(value[k]) for k in sorted(value)) + '}'
    if isinstance(value, list):
        return '[' + ','.join(canonical(v) for v in value) + ']'
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def load_rows(path):
    rows = json.loads(Path(path).read_text(), parse_float=Decimal)
    if not isinstance(rows, list) or not rows:
        raise ValueError('Expected a nonempty reporting API row array')
    columns = set(rows[0])
    required = {'Close Date', 'Account', 'Advisor Name', 'Beneficiary', 'Amount'}
    if not required <= columns:
        raise ValueError('Missing historical reporting fields')
    for row in rows:
        if set(row) != columns:
            raise ValueError('Inconsistent source columns')
        for field in ['Account', 'Advisor Name', 'Beneficiary']:
            if not isinstance(row[field], str) or not row[field].strip():
                raise ValueError(f'Missing {field}')
        date.fromisoformat(row['Close Date'][:10])
        if isinstance(row['Amount'], bool) or not isinstance(row['Amount'], (int, Decimal)):
            raise ValueError('Amount must remain a JSON number')
    return rows


def controls(rows):
    encoded = [canonical(row) for row in rows]
    digest = hashlib.sha256('\n'.join(f'{i + 2}\t{value}' for i, value in enumerate(encoded)).encode()).hexdigest()
    with localcontext() as context:
        context.prec = 100
        amount = str(sum((Decimal(row['Amount']) for row in rows), Decimal(0)))
    return dict(expected_rows=len(rows), expected_rows_sha256=digest,
                expected_amount=amount, source_columns=sorted(rows[0]))


def source_metadata(kind, rows):
    """Verify actual original bytes/cached worksheet values against the API rows."""
    import logging
    import pandas as pd
    from src.utils.connectors.drive import GoogleDrive
    logging.disable(logging.CRITICAL)
    drive = GoogleDrive()
    folder, sheet = SOURCES[kind]
    candidates = drive.get_files_in_folder(folder, include_report_metadata=True)
    latest = drive.get_most_recent_file(candidates)
    if latest.get('mimeType') != 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet':
        raise ValueError('Expected the existing original XLSX source')
    raw = drive.download_file(latest['id'], parse=False)
    # The generic file-info helper omits version; use comparable full metadata.
    after = drive.get_most_recent_file(drive.get_files_in_folder(folder, include_report_metadata=True))
    if any(latest.get(k) != after.get(k) for k in ['id', 'modifiedTime', 'size', 'version']):
        raise ValueError('Source changed during inspection; refresh before import')
    frame = pd.read_excel(io.BytesIO(raw), sheet_name=sheet).fillna('')

    def materialize(value):
        if isinstance(value, dict):
            return {str(k): materialize(v) for k, v in value.items()}
        if isinstance(value, list):
            return [materialize(v) for v in value]
        if pd.isna(value):
            return None
        if isinstance(value, (date, datetime, pd.Timestamp)):
            return value.isoformat()
        return value

    # Match the current application's typed materialized worksheet contract.
    actual = json.loads(json.dumps(materialize(frame.to_dict(orient='records')), allow_nan=False), parse_float=Decimal)
    if actual != rows:
        raise ValueError('Original worksheet differs from the reporting API snapshot')
    return dict(commission_type=kind, source_file_id=latest['id'], source_file_name=latest['name'],
                source_sheet=sheet, source_file_sha256=hashlib.sha256(raw).hexdigest(),
                source_version=str(after['version']), source_modified_at=after['modifiedTime'],
                source_size=len(raw), authorization_note='Owner-authorized historical import, December 8 2026; API issue 326',
                **controls(rows))


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def begin_sql(metadata):
    """Create a baseline once; read back whether existing provenance matches."""
    casts = {'source_columns': 'jsonb', 'source_modified_at': 'timestamptz',
             'source_size': 'bigint', 'expected_rows': 'integer', 'expected_amount': 'numeric'}
    fields = ['commission_type', 'source_file_id', 'source_file_name', 'source_sheet',
              'source_file_sha256', 'source_version', 'source_modified_at', 'source_size',
              'source_columns', 'expected_rows', 'expected_rows_sha256', 'expected_amount', 'authorization_note']
    if set(metadata) != set(fields):
        raise ValueError('Unexpected source provenance fields')
    values = [literal(canonical(metadata[k]) if isinstance(metadata[k], list) else metadata[k])
              + ('::' + casts[k] if k in casts else '') for k in fields]
    predicate = ' AND '.join(f'{k} IS NOT DISTINCT FROM {v}' for k, v in zip(fields, values))
    return f'''INSERT INTO public.commission_history_imports ({','.join(fields)})
VALUES ({','.join(values)}) ON CONFLICT (commission_type) DO NOTHING;
SELECT id,commission_type,state,({predicate}) AS metadata_matches
FROM public.commission_history_imports WHERE commission_type={literal(metadata['commission_type'])};'''


def batch_sql(rows, import_id, offset, limit):
    if offset < 0 or not 1 <= limit <= 2000:
        raise ValueError('Invalid batch bounds')
    batch = [[i + 2, canonical(rows[i])] for i in range(offset, min(offset + limit, len(rows)))]
    return f'SELECT agm_accounting.append_commission_history_rows({literal(import_id)}::uuid, {literal(canonical(batch))}::jsonb) AS inserted;'


def reconciliation_sql(rows, import_id):
    """Independent expected aggregates, computed from the source in Python."""
    groups = defaultdict(Decimal)
    with localcontext() as context:
        context.prec = 100
        for row in rows:
            for dimension, key in [('month', row['Close Date'][:7]), ('account', row['Account']), ('beneficiary', row['Beneficiary'])]:
                groups[dimension, key] += Decimal(row['Amount'])
    values = ','.join(f'({literal(d)},{literal(k)},{v}::numeric)' for (d, k), v in sorted(groups.items()))
    return f'''WITH expected(dimension,key,amount) AS (VALUES {values}),
actual AS (
 SELECT 'month' AS dimension,to_char(close_date,'YYYY-MM') AS key,sum(amount) AS amount FROM public.commission_history_rows WHERE import_id={literal(import_id)}::uuid GROUP BY 2
 UNION ALL SELECT 'account',account,sum(amount) FROM public.commission_history_rows WHERE import_id={literal(import_id)}::uuid GROUP BY 2
 UNION ALL SELECT 'beneficiary',beneficiary,sum(amount) FROM public.commission_history_rows WHERE import_id={literal(import_id)}::uuid GROUP BY 2
)
SELECT count(*) AS compared_groups, count(*) FILTER (WHERE e.amount IS DISTINCT FROM a.amount) AS mismatched_groups FROM expected e FULL JOIN actual a USING(dimension,key);'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['metadata', 'begin', 'controls', 'rows', 'batch', 'reconcile'])
    parser.add_argument('--report-json', required=True, help='Private response from the existing reporting API')
    parser.add_argument('--kind', choices=SOURCES)
    parser.add_argument('--import-id')
    parser.add_argument('--metadata-json', help='Verified metadata JSON from the metadata action; required for begin')
    parser.add_argument('--offset', type=int, default=0)
    parser.add_argument('--limit', type=int, default=1000)
    args = parser.parse_args()
    rows = load_rows(args.report_json)
    if args.action == 'metadata':
        if not args.kind:
            parser.error('--kind is required')
        print(canonical(source_metadata(args.kind, rows)))
    elif args.action == 'begin':
        if not args.metadata_json:
            parser.error('--metadata-json is required')
        metadata = json.loads(args.metadata_json)
        if any(metadata[k] != v for k, v in controls(rows).items()):
            raise ValueError('Metadata does not describe this API snapshot')
        print(begin_sql(metadata))
    elif args.action == 'controls':
        duplicate_extras = sum(n - 1 for n in Counter(canonical(r) for r in rows).values())
        print(canonical(dict(**controls(rows), exact_duplicate_extra_rows=duplicate_extras)))
    elif args.action == 'rows':
        if args.offset < 0 or not 1 <= args.limit <= 2000:
            parser.error('Invalid batch bounds')
        print(canonical([[i + 2, canonical(rows[i])] for i in range(args.offset, min(args.offset + args.limit, len(rows)))]))
    else:
        if not args.import_id:
            parser.error('--import-id is required')
        print(batch_sql(rows, args.import_id, args.offset, args.limit) if args.action == 'batch' else reconciliation_sql(rows, args.import_id))


if __name__ == '__main__':
    main()
