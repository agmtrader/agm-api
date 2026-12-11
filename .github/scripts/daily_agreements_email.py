"""Render the plain-text email from the workflow's compact notification data."""

import argparse
from pathlib import Path

from workflow_email import completed_label, load_data, render_email


REPLAY_WARNING = "Check broker acceptance before replaying a failed or interrupted submission."


def render(data, workflow_result, master, run_url):
    failed = workflow_result == "failure"
    verified = data.get("verified") is True
    headline = "Agreement workflow failed" if failed else "Agreements workflow succeeded"
    batch_label = "batch" if data.get("batchCount") == 1 else "batches"
    counts = [("prepared", "documentsPrepared"), ("skipped", "skipped"), (batch_label, "batchCount")]
    accepted, requested = data.get("accepted"), data.get("formsRequested")
    if verified and not failed:
        headline = "All agreements accepted"
        if type(accepted) is int and type(requested) is int:
            headline = f"{accepted} of {requested} forms accepted"
    if failed:
        counts.insert(0, ("accepted", "accepted"))
    stats = [f"{data[key]} {label}" for label, key in counts if type(data.get(key)) is int]

    details = [f"Master {master}"]
    completed = completed_label(data.get("completedAt"))
    if completed:
        details.append(f"Completed {completed}")
    if stats:
        details.append(", ".join(stats))

    notice = ""
    if failed:
        if verified:
            reason = "IBKR acceptance was verified before a later workflow step failed."
        elif data.get("phase") == "authentication":
            reason = "Authentication failed before any agreement submission was attempted."
        else:
            reason = data.get("note") or "IBKR acceptance could not be verified for every requested form."
        notice = f"{reason}\n{REPLAY_WARNING}"

    return render_email(
        headline=headline,
        details=details,
        notice=notice,
        run_url=run_url,
        run_label="Workflow run and submission receipt",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="")
    parser.add_argument("--status", choices=("success", "failure"), required=True)
    parser.add_argument("--master", required=True)
    parser.add_argument("--run-url", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    body = render(load_data(args.data), args.status, args.master, args.run_url)
    (args.output_dir / "daily-agreements-email.txt").write_text(body, encoding="utf-8")


if __name__ == "__main__":
    main()
