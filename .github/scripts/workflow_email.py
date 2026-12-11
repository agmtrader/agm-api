"""Format plain-text workflow notifications."""

from datetime import datetime, timezone
import json
from textwrap import fill


def completed_label(value):
    if not isinstance(value, str):
        return ""
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return ""
    if timestamp.tzinfo is None:
        return ""
    return timestamp.astimezone(timezone.utc).strftime("%d %b %Y, %H:%M UTC")


def load_data(value):
    try:
        data = json.loads(value)
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def render_email(*, headline, run_label, run_url, details=(), notice="", sections=()):
    blocks = [headline]
    if notice:
        blocks.append(notice)
    if details:
        blocks.append("\n".join(details))
    blocks.append(f"{run_label}\n{run_url}")
    for heading, rows in sections:
        bullets = [
            fill(f"{label} — {value}", width=88, initial_indent="- ", subsequent_indent="  ",
                 break_on_hyphens=False)
            for label, value in rows
        ]
        blocks.append("\n".join([heading, *bullets]))
    return "\n\n".join(blocks) + "\n"
