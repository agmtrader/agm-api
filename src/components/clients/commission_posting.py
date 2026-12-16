"""Review and append management commission batches; never edit sealed history."""
import calendar
import hashlib
import json
import re
from datetime import date, datetime
from decimal import Decimal, localcontext
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src.components.clients.commission_overrides import _principal, HOUSE_VIEWER_EMAILS
from src.components.clients.commission_override_reports import generate_monthly_report, _period, TIMEZONE
from src.utils.connectors.supabase import db
from src.utils.exception import ServiceError


def _month(value):
    if value is None:
        raise ServiceError('Choose a report month.', 400)
    start, _ = _period(value, datetime.now(TIMEZONE).date())
    return start


def _viewer():
    user, edit = _principal()
    if str(user.get('email') or '').strip().lower() not in HOUSE_VIEWER_EMAILS:
        raise ServiceError('Full commission visibility is required to review posting history.', 403)
    return user, edit


def _latest(session, start):
    row = session.execute(text('''SELECT * FROM public.commission_posting_batches
        WHERE month_start=:month ORDER BY revision DESC LIMIT 1'''), {'month': start}).mappings().first()
    return dict(row) if row else None


def _receipt(batch):
    return {**{key: str(batch[key]) for key in ('id', 'month_start', 'actor_id', 'actor_email', 'reason', 'action')},
            'revision': batch['revision'], 'posted_at': batch['posted_at'].isoformat(),
            'line_count': len(batch['lines']), 'review_hash': batch['review_hash']}


def _deltas(target, previous):
    key = lambda row: tuple(row[name] for name in ('account', 'advisor', 'recipient', 'currency', 'classification'))
    values, templates = {}, {}
    with localcontext() as context:
        context.prec = 80
        for rows, sign in ((previous or [], -1), (target, 1)):
            for row in rows:
                identity = key(row)
                values[identity] = values.get(identity, Decimal(0)) + Decimal(row['amount']) * sign
                templates[identity] = row
        return [{**templates[identity], 'amount': str(amount)} for identity, amount in sorted(values.items()) if amount]


def _preview(session, start, action):
    if action not in ('post', 'correct', 'reverse'):
        raise ServiceError('Choose post, correct or reverse.', 400)
    latest = _latest(session, start)
    # Posted history remains reviewable even when the upstream archive is offline.
    if latest and action in ('post', 'reverse'):
        report = latest['snapshot']
    else:
        report = generate_monthly_report(start.strftime('%Y-%m'), session=session)
    target = report if action != 'reverse' else {**report, 'rows': [], 'summary': [], 'currencies': []}
    lines = _deltas(target['rows'], latest['snapshot']['rows'] if latest else [])
    cutoff = session.execute(text('''SELECT max(r.close_date) FROM public.commission_history_rows r
        JOIN public.commission_history_imports i ON i.id=r.import_id WHERE i.commission_type='management' ''')).scalar()
    blockers = []
    baseline = session.execute(text("SELECT state FROM public.commission_history_imports WHERE commission_type='management'")).scalar()
    if baseline != 'verified':
        blockers.append('The historical management baseline must be verified before posting.')
    if start >= datetime.now(TIMEZONE).date().replace(day=1):
        blockers.append('Only completed months can be posted.')
    if not latest and cutoff and start <= cutoff:
        blockers.append('This month is already covered by the sealed historical records.')
    if latest and action == 'post':
        blockers.append('This month is already posted. Use a correction or reversal instead.')
    if not latest and action != 'post':
        blockers.append('Post the month before creating a correction or reversal.')
    if action != 'reverse':
        blockers.extend(report['warnings'])
        if report['status'] != 'monthly_preview' or not report['eligible_fee_rows'] or not report['rows']:
            blockers.append('A complete archived monthly report with eligible fees is required.')
        end = start.replace(day=calendar.monthrange(start.year, start.month)[1])
        if report['source'].get('kind') != 'archive' or (report['source'].get('extract_end') or '') < end.isoformat():
            blockers.append('The archived extract must cover the entire selected month.')
        if report['invalid_fee_rows'] or report['issues']:
            blockers.append('Resolve every source error and missing or invalid override before posting.')
    if not lines:
        blockers.append('There are no commission changes to post.')
    reviewed = {key: value for key, value in target.items() if key != 'generated_at'}
    fingerprint = hashlib.sha256(json.dumps(dict(action=action, previous_id=str(latest['id']) if latest else None,
        snapshot=reviewed, lines=lines), sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()
    totals = {}
    with localcontext() as context:
        context.prec = 80
        for row in lines:
            totals[row['currency']] = totals.get(row['currency'], Decimal(0)) + Decimal(row['amount'])
    return dict(month=start.strftime('%Y-%m'), action=action, review_hash=fingerprint,
                blockers=list(dict.fromkeys(blockers)), can_post=not blockers,
                latest=_receipt(latest) if latest else None, lines=lines,
                totals=[dict(currency=key, amount=str(value)) for key, value in sorted(totals.items())],
                snapshot=target), latest


def preview_posting(month, action='post'):
    _, can_edit = _viewer()
    start = _month(month)

    @db.with_session(commit=False)
    def read(session):
        result, _ = _preview(session, start, action)
        result['can_post'] = result['can_post'] and can_edit
        return result
    return read()


def posting_history(month, before_revision=None):
    _viewer()
    start = _month(month)
    if before_revision is not None and not re.fullmatch(r'[1-9]\d{0,8}', str(before_revision)):
        raise ServiceError('Invalid posting history revision.', 400)

    @db.with_session(commit=False)
    def read(session):
        records = session.execute(text('''SELECT * FROM public.commission_posting_batches
            WHERE month_start=:month AND (:before IS NULL OR revision<:before)
            ORDER BY revision DESC LIMIT 51'''), {'month': start, 'before': int(before_revision) if before_revision else None}).mappings().all()
        return dict(rows=[_receipt(row) for row in records[:50]],
                    next_before_revision=records[49]['revision'] if len(records)>50 else None)
    return read()


def read_posted_batch(batch_id):
    _viewer()
    try:
        batch_id = str(UUID(str(batch_id)))
    except ValueError:
        raise ServiceError('Invalid posting ID.',400) from None

    @db.with_session(commit=False)
    def read(session):
        row = session.execute(text('SELECT * FROM public.commission_posting_batches WHERE id=:id'), {'id':batch_id}).mappings().first()
        if not row:
            raise ServiceError('Posting not found.',404)
        totals = {}
        with localcontext() as context:
            context.prec = 80
            for line in row['lines']:
                totals[line['currency']] = totals.get(line['currency'],Decimal(0))+Decimal(line['amount'])
        return dict(month=row['month_start'].strftime('%Y-%m'),action=row['action'],review_hash=row['review_hash'],
            can_post=False,blockers=['Saved posting: these lines and its audit record are read-only.'],
            latest=_receipt(row),lines=row['lines'],snapshot=row['snapshot'],
            totals=[dict(currency=key,amount=str(value)) for key,value in sorted(totals.items())])
    return read()


def post_commissions(payload):
    user, _ = _principal(write=True)
    if not isinstance(payload, dict) or set(payload) != {'month','action','review_hash','request_id','reason'}:
        raise ServiceError('Provide the reviewed month, action, review hash, request ID and reason.', 400)
    start = _month(payload['month'])
    action, reviewed = payload['action'], payload['review_hash']
    reason = payload['reason']
    if not isinstance(reason, str) or not 1 <= len(reason.strip()) <= 1000:
        raise ServiceError('Enter a reason between 1 and 1000 characters.', 400)
    if not isinstance(reviewed, str) or not re.fullmatch(r'[0-9a-f]{64}', reviewed) or action not in ('post','correct','reverse'):
        raise ServiceError('Invalid reviewed posting.', 400)
    try:
        request_id = str(UUID(str(payload['request_id'])))
    except ValueError:
        raise ServiceError('Invalid posting request ID.', 400) from None

    @db.with_session(max_retries=1)
    def save(session):
        session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"), {'key':'management_posting:'+start.isoformat()})
        existing = session.execute(text('SELECT * FROM public.commission_posting_batches WHERE request_id=:request'), {'request':request_id}).mappings().first()
        if existing:
            if existing['review_hash'] != reviewed or existing['month_start'] != start or existing['action'] != action or existing['reason'] != reason.strip():
                raise ServiceError('This request ID was used for a different posting.', 409)
            return dict(batch=_receipt(existing), replayed=True)
        # Hold existing and newly created override revisions stable until commit.
        session.execute(text('LOCK TABLE public.management_commission_overrides IN SHARE MODE'))
        preview, latest = _preview(session, start, action)
        if preview['review_hash'] != reviewed:
            raise ServiceError('The source, overrides or posted month changed. Review the month again.', 409, code='commission_review_stale')
        if preview['blockers']:
            raise ServiceError('Posting blocked: '+' '.join(preview['blockers']), 409)
        session.execute(text("SELECT set_config('agm.commission_actor_id',:actor,true)"), {'actor':str(user['id'])})
        params=dict(month=start, revision=latest['revision']+1 if latest else 1,
                    previous=str(latest['id']) if latest else None, request=request_id, review=reviewed,
                    action=action, reason=reason.strip(), actor=str(user['id']), email=user['email'],
                    snapshot=json.dumps(preview['snapshot']), lines=json.dumps(preview['lines']))
        try:
            saved = session.execute(text('''INSERT INTO public.commission_posting_batches
                (month_start,revision,previous_id,request_id,review_hash,action,reason,actor_id,actor_email,snapshot,lines)
                VALUES (:month,:revision,:previous,:request,:review,:action,:reason,:actor,:email,CAST(:snapshot AS jsonb),CAST(:lines AS jsonb)) RETURNING *'''),params).mappings().one()
        except IntegrityError:
            raise ServiceError('The month or request was already posted. Reload its history before retrying.',409) from None
        return dict(batch=_receipt(saved), replayed=False)
    return save()
