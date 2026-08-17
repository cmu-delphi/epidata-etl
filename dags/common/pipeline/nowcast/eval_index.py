"""Utilities for generating a sortable HTML index of nowcast evaluation files."""

from __future__ import annotations

import re

_HTML_TEMPLATE = """\
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Nowcast Evals — {pipeline}</title>
  <style>
    body {{ font-family: system-ui, sans-serif; margin: 1.5rem 2rem; padding: 0; }}
    h1 {{ font-size: 1.4rem; margin-bottom: 0.25rem; }}
    p.meta {{ color: #666; font-size: 0.85rem; margin-top: 0; }}
    table {{ border-collapse: collapse; width: 100%; margin-top: 1rem; }}
    th {{ background: #f0f0f0; cursor: pointer; user-select: none; white-space: nowrap; }}
    th:hover {{ background: #e0e0e0; }}
    th, td {{ padding: 0.45rem 0.8rem; border: 1px solid #d0d0d0; text-align: left; }}
    tr:nth-child(even) {{ background: #fafafa; }}
    tr:hover {{ background: #f0f4ff; }}
    th.asc::after {{ content: " ▲"; }}
    th.desc::after {{ content: " ▼"; }}
    a {{ color: #1a73e8; }}
  </style>
</head>
<body>
  <h1>Nowcast Evaluations — {pipeline}</h1>
  <p class="meta">Generated {generated_at} · {count} file(s)</p>
  <table id="t">
    <thead>
      <tr>
        <th data-col="0">Updated</th>
        <th data-col="1">Start Date</th>
        <th data-col="2">End Date</th>
        <th data-col="3">Signal</th>
        <th data-col="4">Geo Level</th>
        <th data-col="5">DOW</th>
        <th data-col="6">File</th>
      </tr>
    </thead>
    <tbody>
{rows}
    </tbody>
  </table>
  <script>
    const ths = document.querySelectorAll('th[data-col]');
    let _col = 0, _dir = -1;
    function sort(col) {{
      _dir = col === _col ? -_dir : -1;
      _col = col;
      const tbody = document.querySelector('#t tbody');
      const rows = [...tbody.rows];
      rows.sort((a, b) => {{
        const av = a.cells[col].dataset.sort ?? a.cells[col].textContent;
        const bv = b.cells[col].dataset.sort ?? b.cells[col].textContent;
        return (av < bv ? -1 : av > bv ? 1 : 0) * _dir;
      }});
      rows.forEach(r => tbody.appendChild(r));
      ths.forEach((th, i) => th.className = i === col ? (_dir === 1 ? 'asc' : 'desc') : '');
    }}
    ths.forEach(th => th.addEventListener('click', () => sort(+th.dataset.col)));
    sort(0);
  </script>
</body>
</html>
"""

_FILENAME_RE = re.compile(
    r"(?P<signal>.+)_(?P<start>\d{4}-\d{2}-\d{2})_(?P<end>\d{4}-\d{2}-\d{2})_(?P<dow>[A-Z][a-z]{2})_(?P<geo>.+)\.html$"
)


def parse_eval_filename(filename: str) -> dict | None:
    """Parse a nowcast eval filename into metadata components.

    Expected format: ``{signal}_{start_date}_{end_date}_{dow}_{geo_type}.html``
    Returns None if the filename doesn't match.
    """
    m = _FILENAME_RE.fullmatch(filename)
    if not m:
        return None
    return {
        "signal": m.group("signal"),
        "start_date": m.group("start"),
        "end_date": m.group("end"),
        "dow": m.group("dow"),
        "geo_type": m.group("geo"),
    }


def generate_eval_index_html(entries: list[dict], pipeline: str, generated_at: str) -> str:
    """Return an HTML index page for *entries*.

    Each entry must have keys: ``updated``, ``start_date``, ``end_date``,
    ``signal``, ``geo_type``, ``dow``, ``filename``.  ``filename`` is used
    as both the link href and display text and should be relative to the
    index (i.e. just the basename when files share a directory).
    """
    rows = []
    for entry in sorted(entries, key=lambda x: x["updated"], reverse=True):
        rows.append(
            f"      <tr>"
            f"<td>{entry['updated']}</td>"
            f"<td>{entry['start_date']}</td>"
            f"<td>{entry['end_date']}</td>"
            f"<td>{entry['signal']}</td>"
            f"<td>{entry['geo_type']}</td>"
            f"<td>{entry['dow']}</td>"
            f'<td><a href="{entry["filename"]}">{entry["filename"]}</a></td>'
            f"</tr>"
        )
    return _HTML_TEMPLATE.format(
        pipeline=pipeline,
        generated_at=generated_at,
        count=len(entries),
        rows="\n".join(rows),
    )
