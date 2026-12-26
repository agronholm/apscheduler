"""
Serve the latest completed timesheet export from a single Django WSGI process.

Requires APScheduler 4 and Django. No external services are needed.
Run in an empty directory: python /path/to/wsgi_django.py
Download: http://127.0.0.1:8000/timesheet.csv
"""

from __future__ import annotations

import csv
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from wsgiref.simple_server import make_server

from django.conf import settings
from django.core.wsgi import get_wsgi_application
from django.http import HttpRequest, HttpResponse
from django.urls import path
from django.views.decorators.cache import never_cache

from apscheduler import Scheduler
from apscheduler.triggers.interval import IntervalTrigger

report = Path("timesheet.csv")
# Synthetic (entry ID, minutes, hourly cents) rows, including one exact repeat:
rows = (("A", 45, 12000), ("B", 30, 9000), ("A", 45, 12000))


def export_timesheet() -> None:
    entries = set(rows)
    minutes = sum(duration for _, duration, _ in entries)
    cents = sum((duration * rate + 30) // 60 for _, duration, rate in entries)

    # Publish only a complete CSV, even if a download overlaps this refresh.
    with TemporaryDirectory(dir=report.parent) as directory:
        pending = Path(directory) / report.name
        with pending.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["generated_at", "duplicates", "minutes", "total_cents"])
            generated = datetime.now(UTC).isoformat()
            writer.writerow([generated, len(rows) - len(entries), minutes, cents])

        pending.replace(report)


@never_cache
def download(request: HttpRequest) -> HttpResponse:
    try:
        contents = report.read_bytes()
    except FileNotFoundError:
        return HttpResponse(
            "First export pending", status=503, headers={"Retry-After": "5"}
        )

    return HttpResponse(contents, content_type="text/csv")


urlpatterns = [path("timesheet.csv", download)]


if __name__ == "__main__":
    settings.configure(ROOT_URLCONF=__name__, ALLOWED_HOSTS=["127.0.0.1"])
    app = get_wsgi_application()
    with make_server("127.0.0.1", 8000, app) as server, Scheduler() as scheduler:
        scheduler.add_schedule(export_timesheet, IntervalTrigger(seconds=10))
        scheduler.start_in_background()
        server.serve_forever()
