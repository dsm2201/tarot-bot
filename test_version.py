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

    def git(self, sha, *, content_type="application/x-git-upload-pack-advertisement"):
        def pkt(ref):
            return f"{4 + len(ref):04x}{ref}".encode("ascii")
        content = (b"001e# service=git-upload-pack\n0000" +
                   pkt("f" * 40 + " HEAD\0symref=HEAD:refs/heads/main\n") +
                   pkt("e" * 40 + " refs/heads/main-dev\n") +
                   pkt(sha + " refs/heads/main\n") + b"0000")
        return httpx.Response(200, content=content, request=self.request,
                              headers={"content-type": content_type})

    async def test_git_uses_exact_branch_without_rest(self):
        self.get.return_value = self.git(self.sha)
        self.assertIn("✅", await version.report())
        self.get.assert_awaited_once()
        self.assertEqual(self.get.call_args.args[0],
                         "https://github.com/dsm2201/tarot-bot.git/info/refs")
        self.assertEqual(self.get.call_args.kwargs["params"], {"service": "git-upload-pack"})

    async def test_git_before_api_even_when_rate_limited(self):
        self.get.side_effect = [
            self.git(self.sha),
            httpx.Response(403, request=self.request, headers={"X-RateLimit-Remaining": "0"})
        ]
        latest, diagnostic = await version.lookup(probe=True)
        self.assertEqual(latest, self.sha)
        self.assertIn("HTTP 403 (лимит)", diagnostic)
        self.assertIn(self.sha, diagnostic)

    async def test_no_false_success_for_corrupt_git_or_unavailable_api(self):
        data = self.git(self.sha).content
        wrong = data.replace(b"refs/heads/main\n", b"refs/heads/more\n")
        for payload in [data[:-3], data + b"x", data.replace(b"0000", b"zzzz", 1),
                        wrong, self.git(self.sha[:7]).content, self.git("z" * 40).content,
                        data[:-4] + data[-65:], b"<html>not git</html>"]:
            self.assertIsNone(version._advertised_main(payload))
        self.get.side_effect = [self.git(self.sha, content_type="text/html"),
                                httpx.Response(429, text="hidden", request=self.request)]
        report = await version.report()
        self.assertIn("⚪", report)
        self.assertIn("HTTP 429", report)
        self.assertNotIn("hidden", report)

    async def test_api_fallback_if_git_times_out(self):
        self.github(self.sha)
        self.get.side_effect = [httpx.ReadTimeout("git"), self.get.return_value]
        self.assertIn("✅", await version.report())
        self.assertEqual(self.get.await_count, 2)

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
        self.assertEqual([call.kwargs["params"] for call in self.get.call_args_list
                          if call.args[0].startswith("https://api.github.com/")],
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
