"""Render both email bodies from the workflow's compact notification data."""

import argparse
from pathlib import Path

from workflow_email import completed_label, load_data, render_email, write_email


REPLAY_WARNING = "Check broker acceptance before replaying a failed or interrupted submission."
RECEIPT_NOTE = "See the Actions run for available per-form results and the downloadable receipt."


def render(data, workflow_result, master, run_url):
    failed = workflow_result == "failure"
    verified = data.get("verified") is True
    status = "ACTION REQUIRED" if failed else "SUCCEEDED"
    headline = "Agreement workflow failed" if failed else "Agreements workflow succeeded"
    counts = [("Prepared", "documentsPrepared"), ("Skipped", "skipped"), ("Batches", "batchCount")]
    accepted, requested = data.get("accepted"), data.get("formsRequested")
    if verified and not failed:
        headline = "All agreements accepted"
        if type(accepted) is int and type(requested) is int:
            headline = f"{accepted} of {requested} forms accepted"
    if failed:
        counts.insert(0, ("Accepted", "accepted"))
    stats = [(label, data[key]) for label, key in counts if type(data.get(key)) is int]

    details = [f"Master {master}"]
    completed = completed_label(data.get("completedAt"))
    if completed:
        details.append(f"Completed {completed}")
    if failed:
        if verified:
            details.append("IBKR acceptance was verified before a later workflow step failed.")
        elif data.get("phase") == "authentication":
            details.append("Authentication failed before any agreement submission was attempted.")
        else:
            details.append(data.get("note") or "IBKR acceptance could not be verified for every requested form.")

    return render_email(
        title="Daily IBKR agreements",
        kind=workflow_result,
        status=status,
        headline=headline,
        details=details,
        notice=REPLAY_WARNING if failed else "",
        metrics=stats,
        run_url=run_url,
        run_note=RECEIPT_NOTE,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="")
    parser.add_argument("--status", choices=("success", "failure"), required=True)
    parser.add_argument("--master", required=True)
    parser.add_argument("--run-url", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    bodies = render(load_data(args.data), args.status, args.master, args.run_url)
    write_email(args.output_dir, "daily-agreements-email", bodies)


if __name__ == "__main__":
    main()
