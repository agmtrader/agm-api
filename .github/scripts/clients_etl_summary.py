"""Format a terminal clients overview for Actions and email; no remote operations."""
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import re


TASK_EXTRACT_STAGES = {
    'load_previous_snapshot': 'load previous task snapshot',
    'load_account_population': 'load account routing inputs',
    'refresh_ibkr_tasks': 'refresh IBKR tasks',
    'encode_and_publish_snapshot': 'encode and publish task snapshot',
}
ACCOUNT_EXCLUSIONS = {
    'account_delinked': 'confirmed delinked',
    'missing_master_account': 'missing master',
    'root_master_account': 'master account itself',
    'unsupported_master_account': 'unsupported parent / STL access deferred',
    'dual_credential_denied': 'HTTP 403 under both configured credentials',
}
OPERATIONAL_RESULTS = ('success', 'completed_with_errors', 'completed_with_accepted_coverage_gaps')
PIPELINE_STAGES = ('extract', 'backup', 'transform')
COVERAGE_SOURCES = ('account_details', 'pending_tasks', 'registration_tasks', 'compliance_tasks')


def text(value):
    return 'unknown' if value is None else ' '.join(str(value).split())


def safe_error(value):
    """Never export raw exceptions/configuration/provider payloads as job outputs."""
    value = str(value or '')
    if value in {'missing_master_account', 'details_master_mismatch', 'details_account_mismatch',
                 'invalid_account_number', 'unsupported_master_account', 'conflicting_master_account',
                 'PermissionError', 'TimeoutError', 'PreconditionFailed', 'NonZeroExitCode', 'DeadlineExceeded',
                 'ValueError', 'ServiceError', 'HTTPError', 'ConnectionError'}:
        return value
    if re.fullmatch(r'\d{3}', value):
        return value
    status = re.fullmatch(r'HTTP (\d{3})', value)
    if status:
        return value
    if re.search(r'(?:Error Code: ?|error ?code.? ?)(1019)', value, re.I):
        return 'IBKR 1019: statement generation in progress'
    if re.fullmatch(r'\d+ account failures \(details below\)', value):
        return value
    return 'Failure details withheld from notifications; see private overview and runtime logs'


def safe_name(value):
    value = str(value or 'unknown')
    return value if re.fullmatch(r'[A-Za-z0-9_. -]{1,80}', value) else 'report'


def section(lines, title, details):
    if not details:
        return
    if lines and lines[-1]:
        lines.append('')
    lines.append(f'{title}:')
    lines.extend(f'  - {text(item)}' for item in details)


def failures(stage, name, key):
    details = []
    if stage.get('error') or stage.get('status') == 'failed':
        details.append(f'{name} stage: {safe_error(stage.get("error"))}')
    for item in stage.get(key, []):
        failed_files = item.get('failed_files', [])
        for file in failed_files:
            details.append(f'{safe_name(item.get("name", name))} / {safe_name(file.get("from") or file.get("file"))}: '
                           f'{safe_error(file.get("error"))}')
        if item.get('status') in ('failed', 'partial') and not failed_files:
            error = item.get('error')
            if not error and item.get('name') == 'account_details' and item.get('summary'):
                error = f'{item["summary"].get("failed", "unknown")} account failures (details below)'
            label = safe_name(item.get('name'))
            stage_label = TASK_EXTRACT_STAGES.get(item.get('task_extract_stage'))
            if stage_label:
                label = f'{label} / {stage_label}'
            reason = safe_error(error)
            if stage_label and reason.startswith('Failure details withheld'):
                reason = safe_error(item.get('error_type'))
            details.append(f'{label}: {reason}')
    return details


def execution_id(payload, execution):
    return (payload.get('run_id') or execution.get('metadata', {}).get('name')
            or os.environ.get('CLIENTS_ETL_EXECUTION'))


def render(payload, execution):
    execution_status = execution.get('status', {})
    run_id = execution_id(payload, execution)
    workflow = (f'{os.environ["GITHUB_SERVER_URL"]}/{os.environ["GITHUB_REPOSITORY"]}'
                f'/actions/runs/{os.environ["GITHUB_RUN_ID"]}')
    lines = [f'Workflow run: {workflow}',
             f'Completed (UTC): {text(execution_status.get("completionTime"))}',
             f'Clients ETL status: {text(payload.get("operational_status"))}',
             f'Execution: {text(run_id)}', f'Raw pipeline: {text(payload.get("status"))}']
    result = payload.get('operational_status')
    label = {'success': 'SUCCESS', 'completed_with_accepted_coverage_gaps': 'SUCCESS — accepted coverage exclusions', 'completed_with_errors': 'PARTIAL — actual processing errors; see affected source below'}.get(result, 'FAILED / UNVERIFIED — terminal evidence required')
    lines.insert(0, 'Operational result: ' + label)
    lines.append('Planned account exclusions and manual-input skips are not processing failures. Account details, pending tasks and registration tasks are separate sources.')
    if run_id:
        lines.append(f'Full overview: gs://agm-datalake-etl-runs/runs/{text(run_id)}/overview.json')
    if payload.get('operational_status') == 'completed_with_errors':
        lines.append('All pipeline stages were attempted; processing errors are listed below. '
                     'Failed or retained stale data is not fresh.')
    if not payload:
        lines.append('Clients job has no retrievable terminal overview. Review execution and workflow logs; '
                     'no API fallback or automatic retry was attempted.')
    stages = payload.get('overview', {})
    extract, backup, transform = (stages.get(name, {}) for name in ('extract', 'backup', 'transform'))
    for name, stage, keys in (
        ('Extract', extract, ('total', 'successful', 'skipped', 'failed')),
        ('Backup', backup, ()),
        ('Transform', transform, ('total', 'successful', 'failed')),
    ):
        counts = ', '.join(f'{key}: {text(stage.get("summary", {}).get(key))}' for key in keys)
        lines.append('')
        lines.append(f'{name} status: {text(stage.get("status"))}' + (f' ({counts})' if keys else ''))
        if name == 'Backup':
            steps = {s.get('name'): s for s in stage.get('steps', [])}
            for key, label, count in (
                ('rename_batch_files', 'Rename batch files', 'renamed'),
                ('sort_batch_files', 'Sort batch files', 'moved'),
                ('clear_batch_folder', 'Clear batch folder', None),
            ):
                step = steps.get(key, {})
                suffix = (f' ({count}: {text(step.get("summary", {}).get(count))}, '
                          f'failed: {text(step.get("summary", {}).get("failed"))})') if count else ''
                lines.append(f'  - {label}: {text(step.get("status"))}{suffix}')
        section(lines, f'{name} failures', failures(stage, name.lower(), 'reports' if name == 'Transform' else 'steps'))

    section(lines, 'Manual input failures', [
        f'{safe_name(item.get("name"))}: {safe_error(item.get("error"))}'
        for item in payload.get('manual_inputs', []) if item.get('status') == 'failed'])

    detail_steps = [s for s in extract.get('steps', []) if s.get('name') == 'account_details']
    for step in detail_steps:
        counts = step.get('summary', {})
        lines.append('')
        lines.append(f'IBKR account details refresh: {text(counts.get("successful"))} fresh, '
                     f'{text(counts.get("failed"))} failed, {text(counts.get("retained_stale"))} retained stale')
        delinked = sum(outcome.get('status') == 'skipped' and outcome.get('reason') == 'account_delinked'
                       for outcome in step.get('outcomes', []))
        if delinked:
            lines.append(f'IBKR delinked: {delinked} skipped after broker confirmation; '
                         'previous details remain historical/stale (identifiers in private overview).')
        for reason, label in (('missing_master_account', 'missing master'),
                              ('root_master_account', 'master account itself'),
                              ('unsupported_master_account', 'unsupported parent / STL access deferred'),
                              ('dual_credential_denied', ACCOUNT_EXCLUSIONS['dual_credential_denied'])):
            skipped = sum(o.get('status') == 'skipped' and o.get('reason') == reason
                          for o in step.get('outcomes', []))
            if skipped:
                lines.append(f'IBKR excluded: {skipped} skipped ({label}); not counted as fresh or failed.')
        if payload.get('operational_status') == 'completed_with_accepted_coverage_gaps':
            lines.append('Account coverage gaps match the accepted baseline; retained stale records are not current.')
        groups = defaultdict(list)
        for outcome in step.get('outcomes', []):
            if outcome.get('status') == 'failed':
                groups[safe_error(outcome.get('error'))].append(text(outcome.get('account_id')))
        details = []
        for error, accounts in sorted(groups.items(), key=lambda pair: (-len(pair[1]), pair[0])):
            details.append(f'{error}: {len(accounts)} accounts (identifiers in private overview)')
        if not details and counts.get('failed'):
            details.append('details unavailable; see full overview')
        section(lines, 'IBKR account failures', details)
        denied_by_both = sum(
            outcome.get('status') == 'failed'
            and [attempt.get('http_status') for attempt in outcome.get('attempts', [])] == [403, 403]
            for outcome in step.get('outcomes', [])
        )
        if denied_by_both:
            lines.append(f'  - {denied_by_both} accounts denied by IBKR under both configured credential contexts')

    for step in extract.get('steps', []):
        if step.get('name') not in ('pending_tasks', 'registration_tasks'):
            continue
        excluded = Counter(o.get('reason') for o in step.get('outcomes', []) if o.get('status') == 'skipped')
        reasons = [f'{excluded[reason]} {label}' for reason, label in ACCOUNT_EXCLUSIONS.items()
                   if excluded[reason]]
        if reasons:
            lines.append(f'{step["name"]} excluded: {", ".join(reasons)}.')

    warnings = []
    for warning in payload.get('warnings', []):
        warnings.append(f'{safe_name(warning.get("name"))}: fallback warning; '
                        f'Backup: {safe_name(warning.get("backup_file"))}. Error: {safe_error(warning.get("error"))}')
    section(lines, 'Report warnings', warnings)

    errors = [f'{key}: {safe_error(payload[key])}' for key in
              ('error', 'error_type', 'error_code', 'error_id', 'overview_publication_error', 'lock_release_error')
              if payload.get(key) is not None]
    if not payload:
        errors.append('overview unavailable')
    for condition in execution_status.get('conditions', []):
        if condition.get('type') == 'Completed' and condition.get('status') != 'True':
            errors.append(f'Cloud Run: {safe_error(condition.get("reason"))}; inspect private execution logs')
    section(lines, 'Runner / execution errors', errors)
    # End with explicit task-source health; missing evidence is never success.
    lines.append('')
    lines.append('Task collection state:')
    steps = {step.get('name'): step for step in extract.get('steps', [])}
    for name in ('compliance_tasks', 'pending_tasks', 'registration_tasks'):
        step = steps.get(name, {})
        counts = step.get('summary', {})
        if name == 'compliance_tasks':
            lines.append(f'  - {name}: {text(step.get("status"))}; manual Portal export, '
                         'publication does not establish fresh broker capture.')
        else:
            lines.append(f'  - {name}: {text(step.get("status"))}; '
                         f'{text(counts.get("successful"))} fresh accounts, '
                         f'{text(counts.get("failed"))} failed, '
                         f'{text(counts.get("retained_stale"))} retained stale, '
                         f'{text(counts.get("unavailable"))} unavailable, '
                         f'{text(counts.get("skipped"))} skipped; '
                         f'{text(counts.get("task_rows"))} task observations (not unique actionable tasks).')
    return '\n'.join(lines)


def load(path):
    try:
        value = json.loads(path.read_text())
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def notification_data(payload, execution):
    """Allow only run metadata, known states, and aggregate counts into the email job."""
    overview = payload.get('overview') or {}
    steps = {step.get('name'): step for step in overview.get('extract', {}).get('steps', [])}

    def snapshot(source, keys):
        stats = source.get('summary', {})
        state = source.get('status')
        return {
            'status': state if state in ('success', 'partial', 'failed', 'skipped') else 'unknown',
            **{key: stats[key] for key in keys if type(stats.get(key)) is int},
        }

    completed = execution.get('status', {}).get('completionTime')
    run_id = execution_id(payload, execution)
    return {
        'overview_available': bool(payload),
        'completed': completed if isinstance(completed, str) and re.fullmatch(
            r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})', completed
        ) else None,
        'execution': run_id if isinstance(run_id, str) and re.fullmatch(r'[A-Za-z0-9_.-]{1,80}', run_id) else None,
        'stages': {
            name: snapshot(overview.get(name, {}), ('successful', 'skipped', 'failed'))
            for name in PIPELINE_STAGES
        },
        'coverage': {
            name: snapshot(steps.get(name, {}), ('successful', 'failed', 'retained_stale', 'unavailable', 'skipped'))
            for name in COVERAGE_SOURCES
        },
        'manual_failures': sum(item.get('status') == 'failed' for item in payload.get('manual_inputs', [])),
        'fallback_warnings': len(payload.get('warnings', [])),
    }


def main():
    temp = Path(os.environ['RUNNER_TEMP'])
    payload = load(temp / 'overview.json')
    execution = load(temp / 'execution.json')
    summary = render(payload, execution)
    (temp / 'clients-etl-summary.txt').write_text(summary + '\n')
    with open(os.environ['GITHUB_OUTPUT'], 'a') as stream:
        stream.write(f'notification={json.dumps(notification_data(payload, execution), separators=(",", ":"))}\n')
        status = payload.get('operational_status')
        if status not in OPERATIONAL_RESULTS:
            status = 'failed'
        stream.write(f'operational_status={status}\n')
    with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as stream:
        stream.write('```text\n' + summary.replace('```', "'''") + '\n```\n')
    print(summary)


if __name__ == '__main__':
    main()
