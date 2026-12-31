import unittest
from unittest.mock import patch

import httpx
import version_info as version


class VersionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.sha = "1234567" + "a" * 33
        self.enterContext(patch.multiple(version, RUNNING_SHA=self.sha, BRANCH="main"))
        client = self.enterContext(patch.object(httpx, "AsyncClient"))
        self.get = client.return_value.__aenter__.return_value.get
        self.request = httpx.Request("GET", "https://api.github.com/")

    def github(self, sha, ref="refs/heads/main"):
        result = {"ref": ref, "object": {"type": "commit", "sha": sha}}
        self.get.return_value = httpx.Response(200, json=result, request=self.request)

    async def test_same_commit(self):
        self.github(self.sha.upper())
        report = await version.report()
        self.assertIn("✅", report)
        self.assertEqual(report.count(self.sha[:7]), 2)
        self.assertIn("МСК", report)
        self.assertEqual(self.get.call_args.args[0],
                         "https://api.github.com/repos/dsm2201/tarot-bot/git/ref/heads/main")

    async def test_explicit_refresh_has_a_fresh_url(self):
        self.github(self.sha)
        with patch.object(version, "time", side_effect=[1000.25, 1002.53]):
            await version.report()
            await version.report()
        self.assertEqual([call.kwargs["params"] for call in self.get.call_args_list],
                         [{"check": 1000}, {"check": 1002}])

    async def test_distinct_full_hashes(self):
        for other in ("b" * 40, self.sha[:-1] + "1"):
            self.github(other)
            report = await version.report()
            self.assertIn("🟠", report)
            self.assertNotIn("✅", report)
            if other.startswith(self.sha[:7]):
                self.assertIn(self.sha, report)
                self.assertIn(other, report)

    async def test_no_render_metadata(self):
        self.github(self.sha)
        with patch.object(version, "RUNNING_SHA", None):
            self.assertNotIn(self.sha[:7], version.admin_title())
            self.assertIn("⚪", await version.report())
        for value in (None, self.sha[:7], "x" * 40, self.sha + "\n", 42):
            self.assertIsNone(version._sha(value))

    async def test_bad_github_response(self):
        for sha, ref in [(self.sha[:7], "refs/heads/main"), (self.sha, "refs/heads/dev")]:
            self.github(sha, ref)
            self.assertIn("⚪", await version.report())
        for status in (200, 403, 429, 503):
            self.get.return_value = httpx.Response(status, text="offline", request=self.request)
            report = await version.report()
            self.assertIn("⚪", report)
            self.assertIn(self.sha[:7], report)
            self.assertNotIn("offline", report)

    async def test_github_timeout(self):
        for failure in (httpx.ReadTimeout("timeout"), TimeoutError()):
            self.get.side_effect = failure
            report = await version.report()
            self.assertIn("⚪", report)
            self.assertIn(self.sha[:7], report)
