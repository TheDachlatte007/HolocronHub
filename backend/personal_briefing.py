"""Read the private edition produced by the Morning Briefing generator."""

from datetime import datetime
from hmac import compare_digest
import json
from pathlib import Path
from urllib.parse import urlsplit

MAX_BYTES = 2_000_000


def safe_url(value):
    try:
        url = urlsplit(value or "")
        if url.scheme in {"http", "https"} and url.hostname and not url.username and not url.password:
            return value
    except ValueError:
        pass
    return None


def pick(item, *keys):
    return {key: item.get(key) for key in keys}


def event_summary(event):
    return pick(event, "title", "start", "end", "all_day", "calendar", "location")


def project_edition(edition):
    generated_at = edition["generated_at"]
    if datetime.fromisoformat(generated_at).utcoffset() is None:
        raise ValueError("Edition timestamp must include a time zone")
    nextcloud = edition.get("nextcloud", {})
    calendar = nextcloud.get("calendar", {})
    tasks = nextcloud.get("tasks", {})
    study = edition.get("study", {})
    editorial = edition.get("editorial", {})

    def stories(lane):
        return [{**pick(item, "title", "topic", "summary", "source"),
                 "url": safe_url(item.get("url"))} for item in editorial.get(lane, [])]

    return {
        "schema_version": 1,
        "generated_at": generated_at,
        "timezone": "Europe/Berlin",
        "events": [event_summary(event) for event in edition.get("events", [])],
        "changes": [{"kind": kind, "event": event_summary(event)} for kind, event in edition.get("changes", [])],
        "reminders": [pick(task, "title", "due") for task in tasks.get("items", []) if not task.get("done")],
        "study": {"pending": study.get("pending"),
                  "materials": [pick(item, "title", "module") for item in study.get("materials", [])]},
        "editorial": {"generated_at": editorial.get("generated_at"), "morning": stories("morning"),
                      "later": stories("later"), "failed_source_count": len(editorial.get("failed_sources", []))},
        "sources": {
            "Google and iCloud calendars": pick(edition.get("calendar", {}), "status", "checked"),
            "Nextcloud calendars": pick(calendar, "status", "checked"),
            "Nextcloud Tasks": pick(tasks, "status", "checked"),
            "ILIAS": pick(study, "status", "checked"),
        },
    }


def read_briefing(path, token, authorization):
    if not path or not token:
        return 404, {"detail": "Personal briefing is disabled"}
    scheme, _, provided = authorization.partition(" ")
    if scheme.lower() != "bearer" or not compare_digest(provided.encode(), token.encode()):
        return 401, {"detail": "Personal briefing access is required"}
    try:
        with Path(path).open("rb") as source:
            payload = source.read(MAX_BYTES + 1)
        if len(payload) > MAX_BYTES:
            raise ValueError("Edition exceeds size limit")
        return 200, project_edition(json.loads(payload))
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return 503, {"detail": "The saved personal briefing is unavailable"}
