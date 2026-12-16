from flask import Blueprint, request

from src.components.clients.commission_overrides import read_overrides, read_override_history, save_override
from src.utils.response import format_response
from src.components.clients.commission_override_reports import generate_monthly_report
from src.utils.exception import ServiceError
from src.components.clients.commission_posting import preview_posting, post_commissions, posting_history, read_posted_batch

bp = Blueprint('commission_overrides', __name__)


@bp.route('/posted_batch', methods=['GET'])
@format_response
def posted_batch_route():
    """Read exact saved lines and source snapshot; AA and Cris only."""
    if set(request.args) != {'id'} or len(request.args.getlist('id')) != 1:
        raise ServiceError('Provide one posting ID.',400)
    return read_posted_batch(request.args.get('id'))

@bp.route('/posting_preview', methods=['GET'])
@format_response
def posting_preview_route():
    """Review exact management posting deltas without writing records."""
    if set(request.args)-{'month','action'} or any(len(request.args.getlist(key))>1 for key in request.args):
        raise ServiceError('Provide one month and action.',400)
    return preview_posting(request.args.get('month'), request.args.get('action','post'))


@bp.route('/posting_history', methods=['GET'])
@format_response
def posting_history_route():
    """Read immutable management posting receipts for a month."""
    if set(request.args)-{'month','before_revision'} or any(len(request.args.getlist(key))>1 for key in request.args):
        raise ServiceError('Invalid posting history arguments.',400)
    return posting_history(request.args.get('month'), request.args.get('before_revision'))


@bp.route('/post', methods=['POST'])
@format_response
def post_commissions_route():
    """Cris confirms reviewed management commissions; retries are idempotent."""
    return post_commissions(request.get_json(silent=True))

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
