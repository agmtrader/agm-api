"""Render an AGM Operations notification as equivalent text and HTML bodies."""

from datetime import datetime, timezone
from html import escape
import json
from string import Template


STATUS_COLORS = {
    "success": ("#eaf8ef", "#14532d"),
    "partial": ("#fff3e5", "#78350f"),
    "failure": ("#fef2f2", "#8a2525"),
}

METRIC = Template("""<td class="panel" style="padding:12px 4px;text-align:center;background:#f1f5f9;border:2px solid #fff">
  <span class="ink" style="display:block;color:#062d47;font-size:23px;font-weight:700;line-height:30px">$value</span>
  <span class="muted" style="color:#475569;font-size:12px;line-height:18px">$label</span>
</td>""")
EMAIL = Template("""<!doctype html>
<html lang="en" dir="ltr">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <meta name="color-scheme" content="light dark">
  <meta name="supported-color-schemes" content="light dark">
  <title>$title</title>
  <style>
    :root { color-scheme: light dark; supported-color-schemes: light dark; }
    @media (prefers-color-scheme: dark) {
      .canvas { background-color:#101923 !important; }
      .card { background-color:#1a2938 !important; }
      .panel { background-color:#22364a !important; border-color:#1a2938 !important; }
      .ink { color:#f1f5f9 !important; }
      .muted { color:#bdcbd9 !important; }
      .success { background-color:#10392b !important; color:#a7f3d0 !important; }
      .partial { background-color:#3e2b1b !important; color:#fed7aa !important; }
      .failure { background-color:#492527 !important; color:#fecaca !important; }
      .notice { background-color:#3e2b1b !important; color:#fed7aa !important; }
    }
    @media (max-width:480px) {
      .inset { padding-left:16px !important; padding-right:16px !important; }
    }
  </style>
</head>
<body class="canvas" style="margin:0;background:#f1f5f9">
  <table role="presentation" lang="en" dir="ltr" class="canvas" width="100%" cellpadding="0" cellspacing="0" style="background:#f1f5f9;font-family:Arial,Helvetica,sans-serif">
    <tr><td align="center" style="padding:24px 12px">
      <table role="presentation" class="card" width="100%" cellpadding="0" cellspacing="0" style="max-width:580px;background:#fff;border-radius:14px;border-spacing:0;overflow:hidden">
        <tr><td class="inset" style="padding:17px 28px;background:#062d47;border-top:4px solid #f26c0d;color:#fff;font-size:15px;font-weight:700;line-height:22px">
          AGM Operations <span style="font-weight:400;color:#c9dbea">&nbsp;/&nbsp; $title</span>
        </td></tr>
        <tr><td class="inset" style="padding:26px 28px 28px">
          <span class="$kind" style="display:inline-block;padding:4px 10px;border-radius:20px;background:$badge_background;color:$badge_color;font-size:12px;font-weight:700;line-height:18px">$status</span>
          <h1 class="ink" style="margin:10px 0 8px;color:#062d47;font-size:28px;line-height:34px">$headline</h1>
          $details
          $warning
          $metrics
          <table role="presentation" cellpadding="0" cellspacing="0"><tr>
            <td bgcolor="#f26c0d" style="border-radius:8px">
              <a href="$run_url" style="display:inline-block;padding:12px 16px;color:#062d47;font-size:14px;font-weight:700;line-height:20px;text-decoration:none">View workflow run</a>
            </td>
          </tr></table>
          <p class="muted" style="margin:12px 0 0;color:#475569;font-size:13px;line-height:19px">$run_note</p>
          $sections
        </td></tr>
      </table>
    </td></tr>
  </table>
</body>
</html>
""")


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


def write_email(directory, name, bodies):
    plain, html = bodies
    (directory / f"{name}.txt").write_text(plain, encoding="utf-8")
    (directory / f"{name}.html").write_text(html, encoding="utf-8")


def render_email(*, title, kind, status, headline, details, run_url, run_note,
                 notice="", metrics=(), sections=()):
    lines = [f"AGM Operations / {title}", "", f"{status} · {headline}", *details]
    details_html = ""
    if details:
        content = "<br>".join(escape(detail) for detail in details)
        details_html = (
            '<p class="muted" style="margin:0 0 18px;color:#475569;font-size:14px;line-height:21px">'
            f'{content}</p>'
        )

    warning = ""
    if notice:
        lines.extend(["", notice])
        warning = (
            '<p class="notice" style="margin:0 0 18px;padding:12px 14px;border-radius:8px;'
            f'background:#fff3e5;color:#78350f;font-size:14px;line-height:21px">{escape(notice)}</p>'
        )

    metrics_html = ""
    if metrics:
        lines.extend(["", *(f"{label}: {value}" for label, value in metrics)])
        cells = "".join(METRIC.substitute(label=escape(label), value=escape(str(value))) for label, value in metrics)
        metrics_html = (
            '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            f'style="margin:0 0 20px;table-layout:fixed"><tr>{cells}</tr></table>'
        )

    lines.extend(["", f"View workflow run: {run_url}", run_note])
    section_html = []
    for heading, rows in sections:
        lines.extend(["", heading, *(f"{label}: {value}" for label, value in rows)])
        section_html.append(
            '<h2 class="ink" style="margin:24px 0 8px;color:#062d47;font-size:17px;line-height:24px">'
            f'{escape(heading)}</h2>'
        )
        for label, value in rows:
            section_html.append(
                '<p class="panel muted" style="margin:0 0 4px;padding:8px 12px;background:#f1f5f9;'
                'color:#475569;font-size:14px;line-height:21px">'
                f'<strong class="ink" style="color:#062d47">{escape(label)}</strong>'
                f' &nbsp;{escape(value)}</p>'
            )
    lines.append("")

    background, color = STATUS_COLORS[kind]
    html = EMAIL.substitute(
        title=escape(title),
        kind=kind,
        badge_background=background,
        badge_color=color,
        status=escape(status),
        headline=escape(headline),
        details=details_html,
        warning=warning,
        metrics=metrics_html,
        run_url=escape(run_url),
        run_note=escape(run_note),
        sections="\n          ".join(section_html),
    )
    return "\n".join(lines), html
