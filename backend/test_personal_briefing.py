import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from .personal_briefing import read_briefing


class PersonalBriefingTests(unittest.TestCase):
    def test_disabled_and_unauthorized_requests_do_not_open_the_file(self):
        with patch("pathlib.Path.open", side_effect=AssertionError("private read")):
            self.assertEqual(read_briefing("", "secret", "")[0], 404)
            self.assertEqual(read_briefing("/private", "", "")[0], 404)
            self.assertEqual(read_briefing("/private", "secret", "Bearer wrong")[0], 401)

    def test_live_shape_is_projected_and_closed_tasks_are_excluded(self):
        edition = {
            "generated_at": "2026-11-27T08:00:00+01:00",
            "events": [{"title": "Lecture", "start": "2026-11-27T09:00:00+01:00",
                        "end": "2026-11-27T10:00:00+01:00", "uid": "upstream-id"}],
            "nextcloud": {"tasks": {"status": "ok", "items": [
                {"title": "Prepare notes", "due": None, "done": False},
                {"title": "Completed task", "done": True}]}},
            "study": {"status": "ok", "pending": 1, "materials": [{"title": "Lecture", "module": "Energy"}]},
            "editorial": {"morning": [{"title": "A story", "url": "javascript:alert(1)"}]},
            "internal_value": "private configuration",
        }
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "edition.json"
            path.write_text(json.dumps(edition))
            status, actual = read_briefing(str(path), "secret", "Bearer secret")
        self.assertEqual(status, 200)
        self.assertEqual(actual["schema_version"], 1)
        self.assertEqual(actual["reminders"], [{"title": "Prepare notes", "due": None}])
        self.assertEqual(actual["events"][0]["title"], "Lecture")
        self.assertIsNone(actual["editorial"]["morning"][0]["url"])
        self.assertNotIn("upstream-id", json.dumps(actual))
        self.assertNotIn("private configuration", json.dumps(actual))

    def test_broken_or_absent_edition_is_reported_as_unavailable(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "edition.json"
            self.assertEqual(read_briefing(str(path), "secret", "Bearer secret")[0], 503)
            path.write_text("{")
            self.assertEqual(read_briefing(str(path), "secret", "Bearer secret")[0], 503)
