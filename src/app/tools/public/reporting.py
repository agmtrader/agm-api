from flask import Blueprint, request, g, send_file
from io import BytesIO
import re
from src.components.tools.public.reporting import get_clients_report, get_client_fees_report, get_nav_report, get_nav_report_monthly, get_bond_report, get_stocks_report, get_etfs_report, get_ust_bond_report, get_proposals_equity_report, get_open_positions_report, get_deposits_withdrawals, get_monthly_deposits_withdrawals, get_trades_report, get_brokerage_commissions, get_management_commissions, get_ending_balances_from_statements, get_ibkr_details, get_ibkr_statement_summary, get_ibkr_statement_transactions
from src.utils.response import format_response
from src.components.tools.public.trade_confirmations import get_trade_confirmations_report
from src.components.tools.public.account_performance import get_account_performance
from src.components.tools.public import accounting_statements as accounting
from src.utils.authz import require_scope
from src.utils.exception import ServiceError
from src.components.tools.public.reporting import get_compliance_tasks_report
from src.components.tools.public.reporting import get_task_snapshot_rows
from src.components.tools.public.reporting import get_tasks_review

bp = Blueprint('reporting', __name__)


@bp.route('/compliance_tasks', methods=['GET'])
@require_scope('all')
@format_response
def compliance_tasks_route():
    return get_compliance_tasks_report(request.args.get('account_id')), 200, {'Cache-Control': 'private, no-store'}


def _task_snapshot_response(source):
    from src.components.tools.private.ibkr_task_refresh import encode_snapshot, snapshot_view
    account_id = request.args.get('account_id')
    status = request.args.get('status', 'all')
    try:
        offset, limit = int(request.args.get('offset', '0')), int(request.args.get('limit', '500'))
        # Validate before any source read, including an empty/unavailable report.
        snapshot_view([], source, account_id, status=status, offset=offset, limit=limit)
    except (TypeError, ValueError):
        raise ServiceError('Invalid task report account, status or pagination.', 400)
    output_format = request.args.get('format', 'json')
    if output_format not in ('json', 'csv'):
        raise ServiceError('Task report format must be json or csv.', 400)
    if output_format == 'csv' and (status != 'all' or 'offset' in request.args or 'limit' in request.args):
        raise ServiceError('CSV downloads contain the full selected-account snapshot; use JSON for status/pagination filters.', 400)
    rows = get_task_snapshot_rows(source)
    if output_format == 'csv':
        selected = [row for row in rows if account_id is None or row['account_id'] == account_id]
        response = send_file(BytesIO(encode_snapshot(selected)), as_attachment=True,
                             download_name=f'ibkr_{source}_tasks.csv', mimetype='text/csv')
        response.headers['Cache-Control'] = 'private, no-store'
        return response
    return snapshot_view(rows, source, account_id, status=status, offset=offset, limit=limit), 200, {'Cache-Control': 'private, no-store'}


@bp.route('/pending_tasks', methods=['GET'])
@require_scope('all')
@format_response
def pending_task_snapshot_route():
    """Read the daily pending-task CSV snapshot; account_id/status/offset/limit filter JSON, format=csv downloads the full selected snapshot."""
    return _task_snapshot_response('pending')


@bp.route('/registration_tasks', methods=['GET'])
@require_scope('all')
@format_response
def registration_task_snapshot_route():
    """Read daily registration tasks/history; account_id/status/offset/limit filter JSON, format=csv downloads the full selected snapshot."""
    return _task_snapshot_response('registration')


@bp.route('/tasks_review', methods=['GET'])
@require_scope('all')
@format_response
def tasks_review_route():
    """Read paginated task observations or account coverage from the three saved snapshots; no live broker requests."""
    return get_tasks_review(request.args), 200, {'Cache-Control': 'private, no-store'}


@bp.route('/unfunded_accounts_review', methods=['GET'])
@require_scope('all')
@format_response
def unfunded_accounts_review_route():
    """Preview the funding-reminder batch using the saved reporting data."""
    from src.components.tools.private.unfunded_accounts import get_unfunded_accounts_review

    return get_unfunded_accounts_review(), 200, {'Cache-Control': 'private, no-store'}


def _sls_outreach_admin():
    email = str(g.current_user.get('email') or '').lower()
    if not email.endswith('@agmtechnology.com'):
        raise ServiceError('SLS outreach requires an AGM administrator.', 403)


@bp.route('/sls_outreach/<account_id>', methods=['GET', 'POST'])
@require_scope('all')
@format_response
def sls_outreach_route(account_id):
    from src.components.clients import sls_outreach
    _sls_outreach_admin()
    account_id = sls_outreach.identifier(account_id)
    if request.method == 'GET':
        offset = request.args.get('offset', default=0, type=int)
        if offset < 0:
            raise ServiceError('Invalid outreach history offset.', 400)
        return sls_outreach.outreach_context(account_id, offset), 200, {'Cache-Control': 'private, no-store'}
    payload = request.get_json()
    if not isinstance(payload, dict):
        raise ServiceError('An outreach request is required.', 400)
    if payload.get('action') == 'preview':
        return sls_outreach.preview(account_id, payload), 200, {'Cache-Control': 'private, no-store'}
    if payload.get('action') == 'send':
        return sls_outreach.send(account_id, g.current_principal_id, payload), 200, {'Cache-Control': 'private, no-store'}
    raise ServiceError('Invalid outreach action.', 400)


@bp.route('/account_performance', methods=['GET'])
@require_scope('all')
@format_response
def account_performance_route():
    return get_account_performance(
        request.args.get('start_date'), request.args.get('end_date'),
    ), 200, {'Cache-Control': 'private, no-store'}


def _read_report_view(load, fields, extra_views=None):
    view = request.args.get('view', 'full')
    if view not in ('full', 'summary') and view not in (extra_views or {}):
        raise ServiceError('view must be full or summary', 400)
    rows = load()
    if view == 'full':
        return rows
    selected_fields = (extra_views or {}).get(view, fields)
    return [{field: row.get(field) for field in selected_fields} for row in rows]


def _accounting_payload():
    if request.content_length and request.content_length > 36 * 1024 * 1024:
        raise ServiceError('The accounting request exceeds its size limit.', 413)
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        raise ServiceError('Provide a JSON object for this accounting request.', 400)
    return payload


@bp.route('/accounting_statements', methods=['GET'])
@require_scope('all')
@format_response
def accounting_inventory_route():
    if request.args.get('refresh') == '1':
        accounting.clear_cache()
    return accounting.inventory_report(request.args.get('year'), request.args.get('account'))


@bp.route('/accounting_statements/detail', methods=['GET'])
@require_scope('all')
@format_response
def accounting_detail_route():
    row = accounting.analyze_month(request.args.get('account'), request.args.get('year'), request.args.get('month'))
    if request.args.get('transactions') == '0':
        row.pop('transactions', None)
    return row


@bp.route('/accounting_statements/accounts', methods=['GET', 'POST'])
@require_scope('all')
@format_response
def accounting_accounts_route():
    if request.method == 'GET':
        if request.args.get('refresh') == '1':
            accounting.clear_cache()
        return accounting.load_registry()
    payload = _accounting_payload()
    return accounting.save_registry(payload.get('accounts'), payload.get('revision'), g.current_principal_id)


@bp.route('/accounting_statements/upload', methods=['POST'])
@require_scope('all')
@format_response
def accounting_upload_route():
    payload = _accounting_payload()
    return accounting.upload_original(payload.get('account'), payload.get('year'), payload.get('month'),
                                     payload.get('filename', ''), payload.get('content'), g.current_principal_id)


@bp.route('/accounting_statements/download', methods=['POST'])
@require_scope('all')
@format_response
def accounting_download_route():
    payload = _accounting_payload()
    content, filename = accounting.download_original(payload.get('account'), payload.get('year'), payload.get('month'), payload.get('source_key'))
    response = send_file(BytesIO(content), as_attachment=True, download_name=filename, mimetype='application/octet-stream')
    response.headers['Cache-Control'] = 'private, no-store'
    return response


@bp.route('/accounting_statements/annual_download', methods=['POST'])
@require_scope('all')
@format_response
def accounting_annual_download_route():
    payload = _accounting_payload()
    content, filename = accounting.annual_bundle(payload.get('year'), payload.get('account'), payload.get('institution'))
    response = send_file(BytesIO(content), as_attachment=True, download_name=filename, mimetype='application/zip')
    response.headers['Cache-Control'] = 'private, no-store'
    return response

@bp.route('/trade_confirmations', methods=['GET'])
@require_scope('all')
@format_response
def get_trade_confirmations_route():
    """Read the grouped all-account trade confirmations from Flex Query 1215183."""
    return get_trade_confirmations_report()

# Clients
@bp.route('/clients', methods=['GET'])
@format_response
def get_clients_report_route():
    """Read the base clients reporting dataset."""
    return _read_report_view(get_clients_report, (
        'Account ID', 'Alias', 'Status', 'sheet_name', 'Title', 'SLS Devices', 'Email Address',
    ))

@bp.route('/clients/fees', methods=['GET'])
@format_response
def get_client_fees_report_route():
    """Read the client fees reporting dataset."""
    return get_client_fees_report()

@bp.route('/nav', methods=['GET'])
@format_response
def get_nav_report_route():
    """Read the NAV reporting dataset."""
    return _read_report_view(get_nav_report, ('ClientAccountID', 'Total', 'ReportDate'), {
        'cash': ('ClientAccountID', 'AccountAlias', 'Cash', 'Cash %', 'Total', 'ReportDate'),
    })

@bp.route('/nav/monthly', methods=['GET'])
@format_response
def get_nav_report_monthly_route():
    """Read monthly NAV figures filtered by one or more years and months."""
    years = request.args.get('years', request.args.get('year', '')).split(',')
    months = request.args.get('months', request.args.get('month', '')).split(',')

    years = [y.strip() for y in years if y.strip()]
    months = [m.strip() for m in months if m.strip()]

    return get_nav_report_monthly(years, months)

@bp.route('/open_positions', methods=['GET'])
@format_response
def get_open_positions_report_route():
    """Read the open positions reporting dataset."""
    account_ids = [value.strip() for value in request.args['account_ids'].split(',') if value.strip()] if 'account_ids' in request.args else None
    view = request.args.get('view', 'full')
    if view not in ('full', 'count'):
        raise ServiceError('view must be full or count', 400)
    rows = get_open_positions_report(include_quotes=view == 'full' and request.args.get('quotes') == '1', account_ids=account_ids)
    if view == 'count':
        return {'count': sum(bool(str('' if row.get('OpenDateTime') is None else row.get('OpenDateTime')).strip()) for row in rows)}
    return rows

@bp.route('/trades', methods=['GET'])
@format_response
def get_trades_report_route():
    """Read trades for explicit comma-separated years and months (01–12). Use one or two months per request for large reports."""
    years = request.args.get('years', '').split(',')
    months = request.args.get('months', '').split(',')
    years = [y.strip() for y in years if y.strip()]
    months = [m.strip() for m in months if m.strip()]

    if not years or not months:
        raise ServiceError('Supply both years and months for the trades report.', 400, code='trade_period_required')
    if any(not re.fullmatch(r'[0-9]{4}', year) for year in years) or any(
        not re.fullmatch(r'0?[1-9]|1[0-2]', month) for month in months
    ):
        raise ServiceError('Use four-digit years and months from 01 through 12.', 400, code='invalid_trade_period')

    return get_trades_report(list(dict.fromkeys(years)), list(dict.fromkeys(month.zfill(2) for month in months)))

@bp.route('/ibkr_details', methods=['GET'])
@format_response
def get_ibkr_details_route():
    """Download the daily backup of IBKR account details, including account, financial, and account holder information."""
    view = request.args.get('view', 'full')
    if view == 'full':
        return get_ibkr_details()
    if view in ('countries', 'financial_review'):
        projected = []
        for row in get_ibkr_details():
            if not isinstance(row, dict):
                continue
            details = row.get('ibkrdetails') if isinstance(row.get('ibkrdetails'), list) else [row]
            for detail in details:
                if not isinstance(detail, dict):
                    continue
                account = detail.get('account') if isinstance(detail.get('account'), dict) else {}
                if view == 'countries':
                    people = detail.get('associatedPersons')
                    person = people[0] if isinstance(people, list) and people and isinstance(people[0], dict) else {}
                    residence = person.get('residence') if isinstance(person.get('residence'), dict) else {}
                    projected.append({
                        'account': {'accountId': account.get('accountId')},
                        'associatedPersons': [{'residence': {'country': residence.get('country')}}],
                    })
                else:
                    projected.append({
                        'account': {key: account[key] for key in ('accountId', 'riskScore', 'equity') if key in account},
                        **{key: detail[key] for key in ('financialInformation', 'sourcesOfWealth') if key in detail},
                    })
        return projected
    account_id = request.args.get('account_id', '')
    if view != 'fee' or not re.fullmatch(r'[A-Z]\d{1,20}', account_id):
        raise ServiceError('Provide a valid account_id and fee view', 400)
    for row in get_ibkr_details():
        details = row.get('ibkrdetails') if isinstance(row.get('ibkrdetails'), list) else [row]
        for detail in details:
            account = detail.get('account') or {}
            if str(account.get('accountId') or '').strip() == account_id:
                return {'feeTemplate': next((value for value in (
                    account.get('feeTemplate'), detail.get('feeTemplate'), account.get('fee_template'),
                ) if value is not None), None)}
    return {'feeTemplate': None}

@bp.route('/deposits_withdrawals', methods=['GET'])
@format_response
def get_deposits_withdrawals_route():
    """Read the deposits and withdrawals reporting dataset."""
    return get_deposits_withdrawals()

@bp.route('/deposits_withdrawals/monthly', methods=['GET'])
@format_response
def get_monthly_deposits_withdrawals_route():
    """Read deposits and withdrawals filtered by date range or one or more years and months."""
    years = request.args.get('years', request.args.get('year', '')).split(',')
    months = request.args.get('months', request.args.get('month', '')).split(',')
    start_date = request.args.get('start_date', '').strip() or None
    end_date = request.args.get('end_date', '').strip() or None

    years = [y.strip() for y in years if y.strip()]
    months = [m.strip() for m in months if m.strip()]

    return get_monthly_deposits_withdrawals(years, months, start_date=start_date, end_date=end_date)

# Market data
@bp.route('/rtd', methods=['GET'])
@format_response
def get_bond_report_route():
    """Download the large RTD bond list dataset, similar in scope to the U.S. Treasury bond report."""
    view = request.args.get('view', 'full')
    if view not in ('full', 'analysis'):
        raise ServiceError('view must be full or analysis', 400)
    rows = get_bond_report()
    if view == 'full':
        return rows
    fields = ('Issuer', 'issuer', 'Symbol', 'symbol', 'Company', 'Coupon', 'coupon',
              'Maturity', 'maturity', 'Maturity Date', 'maturityDate', 'Years to Maturity', 'yearsToMaturity',
              'Current Yield', 'currentYield', 'currentYieldPct', 'CY', 'cy', 'Conid', 'conid', 'ISIN', 'isin',
              'Description', 'description', 'Financial Instrument', 'Name', 'name', 'S&P Equivalent', 'SP Equivalent',
              'ratingKey', 'Ratings', 'ratings', 'Rating', 'Price', 'price', 'ASK', 'Ask', 'ask', 'BID', 'Bid', 'bid', 'Currency', 'currency')
    return [{key: row[key] for key in fields if key in row} for row in rows]

@bp.route('/stocks', methods=['GET'])
@format_response
def get_stocks_report_route():
    """Read the stocks reporting dataset."""
    return get_stocks_report()

@bp.route('/etfs', methods=['GET'])
@format_response
def get_etfs_report_route():
    """Read the ETFs reporting dataset."""
    return get_etfs_report()

@bp.route('/ust_bonds', methods=['GET'])
@format_response
def get_ust_bond_report_route():
    """Read the U.S. Treasury bonds reporting dataset."""
    return get_ust_bond_report()

# ?
@bp.route('/proposals_equity', methods=['GET'])
@format_response
def get_proposals_equity_report_route():
    """Read the proposals equity reporting dataset."""
    return get_proposals_equity_report()

# Commissions
@bp.route('/brokerage_commissions', methods=['GET'])
@format_response
def get_brokerage_commissions_route():
    """Read the brokerage commissions reporting dataset."""
    return get_brokerage_commissions()

@bp.route('/management_commissions', methods=['GET'])
@format_response
def get_management_commissions_route():
    """Read the management commissions reporting dataset."""
    return get_management_commissions()

@bp.route('/ending_balances_from_statements', methods=['GET'])
@format_response
def get_ending_balances_from_statements_route():
    """Read ending balances derived from account statements."""
    return get_ending_balances_from_statements()

@bp.route('/ibkr_statement_summary', methods=['GET'])
@format_response
def get_ibkr_statement_summary_route():
    """Read monthly IBKR account-value summaries from Drive statements."""
    accounts = [value.strip() for value in request.args.get('accounts', request.args.get('account', '')).split(',') if value.strip()]
    years = [value.strip() for value in request.args.get('years', request.args.get('year', '')).split(',') if value.strip()]
    months = [value.strip() for value in request.args.get('months', request.args.get('month', '')).split(',') if value.strip()]
    return get_ibkr_statement_summary(accounts, years, months)

@bp.route('/ibkr_statement_transactions', methods=['GET'])
@format_response
def get_ibkr_statement_transactions_route():
    """Read IBKR Base Currency Summary transactions from Drive statements."""
    accounts = [value.strip() for value in request.args.get('accounts', request.args.get('account', '')).split(',') if value.strip()]
    years = [value.strip() for value in request.args.get('years', request.args.get('year', '')).split(',') if value.strip()]
    months = [value.strip() for value in request.args.get('months', request.args.get('month', '')).split(',') if value.strip()]
    return get_ibkr_statement_transactions(accounts, years, months)
