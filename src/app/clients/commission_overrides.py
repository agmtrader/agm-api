from flask import Blueprint, request

from src.components.clients.commission_overrides import read_overrides, read_override_history, save_override
from src.utils.response import format_response
from src.components.clients.commission_override_reports import generate_monthly_report
from src.utils.exception import ServiceError

bp = Blueprint('commission_overrides', __name__)


@bp.route('/monthly_report', methods=['GET'])
@format_response
def monthly_report_route():
    """Preview monthly allocations using current saved splits. Optional month: YYYY-MM; no future months."""
    if set(request.args) - {'month'} or len(request.args.getlist('month')) > 1:
        raise ServiceError('Provide only one report month in YYYY-MM format.', 400)
    return generate_monthly_report(request.args.get('month'))


@bp.after_request
def private_response(response):
    response.headers['Cache-Control'] = 'private, no-store'
    response.vary.add('Authorization')
    return response


@bp.route('/read', methods=['GET'])
@format_response
def read_route():
    """Read current splits; the API redacts AGM/AGA values for other staff."""
    return read_overrides()


@bp.route('/history', methods=['GET'])
@format_response
def history_route():
    """Read an account's immutable revisions, with the same visibility rules."""
    return read_override_history(request.args.get('account'), request.args.get('before_version'))


@bp.route('/save', methods=['POST'])
@format_response
def save_route():
    """Create or revise a split as the authenticated editor."""
    return save_override(request.get_json(silent=True))
