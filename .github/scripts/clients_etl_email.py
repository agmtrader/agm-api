"""Render the plain-text Clients ETL notification from its sanitized aggregate summary."""

import os
from pathlib import Path

from workflow_email import completed_label, load_data, render_email


STATES = {
    'success': 'Succeeded',
    'partial': 'Partial',
    'failed': 'Failed',
    'skipped': 'Skipped',
    'unknown': 'Unavailable',
}
RESULTS = {
    'success': 'Clients ETL completed',
    'completed_with_errors': 'Clients ETL completed with errors',
    'completed_with_accepted_coverage_gaps': 'Clients ETL completed with accepted coverage gaps',
    'failed': 'Clients ETL workflow failed',
}
SOURCES = (
    ('account_details', 'Account details'),
    ('pending_tasks', 'Pending tasks'),
    ('registration_tasks', 'Registration tasks'),
    ('compliance_tasks', 'Compliance tasks'),
)
STAGE_COUNTS = (('successful', 'succeeded'), ('skipped', 'skipped'), ('failed', 'failed'))
COVERAGE_COUNTS = (
    ('successful', 'fresh accounts'), ('failed', 'failed'), ('retained_stale', 'retained stale'),
    ('unavailable', 'unavailable'), ('skipped', 'skipped'),
)


def describe(snapshot, counts):
    state = STATES.get(snapshot.get('status'), STATES['unknown'])
    values = [f'{snapshot[key]:,} {label}' for key, label in counts if key in snapshot]
    return f'{state} ({", ".join(values)})' if values else state


def impact(coverage):
    affected = []
    for key, label in SOURCES:
        source = coverage.get(key, {})
        if source.get('status') in ('failed', 'partial') or source.get('failed', 0):
            counts = [
                f'{source[field]:,} {description}' for field, description in COVERAGE_COUNTS[1:4]
                if source.get(field)
            ]
            affected.append(f'{label} — {", ".join(counts) or STATES[source["status"]]}')
    return '\n'.join(affected)


def render(data, workflow_result, operational_status, run_url):
    result = 'failed' if workflow_result == 'failure' else operational_status
    headline = RESULTS.get(result, RESULTS['success'])
    details = []
    completed = completed_label(data.get('completed'))
    if completed:
        details.append(f'Completed {completed}')
    if data.get('execution'):
        details.append(f'Execution {data["execution"]}')

    overview_available = data.get('overview_available')
    coverage = data.get('coverage', {})
    notice = ''
    if not overview_available:
        notice = 'Terminal overview unavailable. Open the workflow run to review the logs.'
    elif result == 'failed':
        notice = 'Review the workflow logs for the failure. Available results are listed below.'
    elif result == 'completed_with_errors':
        notice = impact(coverage) or 'Some stages reported processing errors. The stage and coverage results are shown below.'
    elif result == 'completed_with_accepted_coverage_gaps':
        notice = 'Coverage gaps match the accepted baseline. Retained stale records are historical.'

    sections = []
    if overview_available:
        stages = data.get('stages', {})
        sections.append(('Pipeline stages', [
            (name.title(), describe(stages.get(name, {}), STAGE_COUNTS))
            for name in ('extract', 'backup', 'transform')
        ]))
        sources = []
        for key, label in SOURCES:
            snapshot = coverage.get(key, {})
            if key == 'compliance_tasks':
                state = f'{describe(snapshot, ())} (manual Portal export)'
            else:
                state = describe(snapshot, COVERAGE_COUNTS)
            sources.append((label, state))
        sections.append(('IBKR data coverage', sources))
        exceptions = [
            (label, str(data[key])) for key, label in
            (('manual_failures', 'Manual input failures'), ('fallback_warnings', 'Fallback warnings'))
            if data.get(key)
        ]
        if exceptions:
            sections.append(('Other items to review', exceptions))

    return render_email(
        headline=headline,
        details=details,
        notice=notice,
        run_url=run_url,
        run_label='Workflow run and full diagnostics' if overview_available else 'Workflow run',
        sections=sections,
    )


def main():
    body = render(
        load_data(os.environ.get('NOTIFICATION', '')),
        os.environ['WORKFLOW_RESULT'],
        os.environ.get('OPERATIONAL_STATUS', ''),
        os.environ['RUN_URL'],
    )
    (Path(os.environ['RUNNER_TEMP']) / 'clients-etl-email.txt').write_text(body, encoding='utf-8')


if __name__ == '__main__':
    main()
