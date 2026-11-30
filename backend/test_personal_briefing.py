import io
import json
import os
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from backend import main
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

    def test_briefing_access_token_normalizes_and_strips_whitespace(self):
        self.assertEqual(main._normalize_settings({})["feed"]["briefing_access_token"], "")
        normalized = main._normalize_settings({"feed": {"briefing_access_token": "  test-token-value \n"}})
        self.assertEqual(normalized["feed"]["briefing_access_token"], "test-token-value")

    def test_patch_settings_preserves_server_briefing_token_env(self):
        with patch.dict(os.environ, {"HOLOCRON_BRIEFING_TOKEN": "server-env-token"}):
            patched = main._patch_settings(main._normalize_settings({}), {"feed": {"briefing_access_token": "ui-saved-token"}})
            main._apply_settings_env(patched)
            self.assertEqual(patched["feed"]["briefing_access_token"], "ui-saved-token")
            self.assertEqual(os.environ.get("HOLOCRON_BRIEFING_TOKEN"), "server-env-token")

            cleared = main._patch_settings(patched, {"feed": {"briefing_access_token": ""}})
            main._apply_settings_env(cleared)
            self.assertEqual(cleared["feed"]["briefing_access_token"], "")
            self.assertEqual(os.environ.get("HOLOCRON_BRIEFING_TOKEN"), "server-env-token")

    def test_runtime_backup_handles_briefing_token_secret_scope(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "data").mkdir()
            settings = main._normalize_settings({"feed": {"briefing_access_token": "backup-test-token"}})
            with patch.object(main, "BASE_DIR", root), patch.object(main, "_load_settings", return_value=settings), patch.object(main, "_load_tldr_imap_config", return_value={}):
                with zipfile.ZipFile(io.BytesIO(main._build_runtime_backup(include_secrets=False))) as public_zip:
                    self.assertNotIn("data/settings.json", public_zip.namelist())
                with zipfile.ZipFile(io.BytesIO(main._build_runtime_backup(include_secrets=True))) as private_zip:
                    restored = json.loads(private_zip.read("data/settings.json"))
                    self.assertEqual(restored["feed"]["briefing_access_token"], "backup-test-token")
