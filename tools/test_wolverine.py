"""Synthetic GitHub and NuGet responses. No network or dependency installation."""

import contextlib
import io
import json
import unittest
from unittest.mock import Mock, patch

import wolverine as check


class Freshness(unittest.TestCase):
    def setUp(self):
        self.source, self.main = "a" * 40, "b" * 40
        self.pin = {
            "target": {"tag": "V7.9.0", "release_id": 10, "commit": self.source},
            "last_assessed": {"version": "6.0.0", "commit": "c" * 40, "scope": "partial"},
            "observed_main": "d" * 40,
        }
        self.release = dict(id=10, tag_name="V7.9.0", draft=False,
                            prerelease=False, target_commitish="main")
        self.tag = dict(type="commit", sha=self.source)
        self.delta = dict(ahead_by=5, behind_by=2)
        self.responses = {
            f"{check.API}/releases/latest": self.release,
            f"{check.API}/git/ref/tags/V7.9.0": {"object": self.tag},
            f"{check.API}/git/ref/heads/main": {"object": dict(type="commit", sha=self.main)},
            f"{check.API}/compare/{self.source}...{self.main}?per_page=1": self.delta,
        }
        self.package("7.9.0", self.source)

    def package(self, version, commit):
        self.responses[f"{check.NUGET}/index.json"] = {
            "versions": [version, "7.9.0", "8.0.0-rc.1", "6.90.0"]}
        self.responses[f"{check.NUGET}/{version}/wolverinefx.nuspec"] = f"""
            <package xmlns="urn:test"><metadata>
            <id>WolverineFx</id><version>{version}</version>
            <repository type="git" url="http://github.com/jasperfx/wolverine"
                        commit="{commit}"/></metadata></package>""".encode()

    def verify(self, status, *messages):
        def fetch(url):
            response = self.responses[url]
            if isinstance(response, Exception):
                raise response
            return response if isinstance(response, bytes) else json.dumps(response).encode()

        path = Mock()
        path.read_bytes.return_value = json.dumps(self.pin).encode()
        with contextlib.redirect_stdout(io.StringIO()) as output:
            result = check.run(path, fetch)
        text = output.getvalue()
        self.assertEqual(result, status, text)
        for message in messages:
            self.assertIn(message, text)

    def test_main_divergence_is_separate_from_stable_and_assessment(self):
        self.verify(0, "Assessment is stale", "5 main-only, 2 release-only",
                    check.compare(self.pin["observed_main"], self.main))

    def test_numeric_upgrade_and_annotated_tag(self):
        self.release.update(tag_name="V7.10.0", id=11)
        self.responses[f"{check.API}/git/ref/tags/V7.10.0"] = {
            "object": dict(type="tag", sha="f" * 40)}
        self.responses[f"{check.API}/git/tags/{'f' * 40}"] = {"object": self.tag.copy()}
        self.package("7.10.0", self.source)
        self.tag["sha"] = "e" * 40
        self.verify(1, "new stable release", "recorded tag moved", "WolverineFx 7.10.0")

    def test_moved_release_and_package_disagreement(self):
        self.release["id"] = 11
        self.verify(1, "replaced")
        self.release["id"] = 10
        self.pin["target"]["commit"] = "e" * 40
        self.verify(1, "moved")
        self.pin["target"]["commit"] = self.source
        self.package("7.9.0", "f" * 40)
        self.verify(1, "package and tag commits differ")
        self.package("7.10.0", self.source)
        self.verify(1, "versions differ")

    def test_missing_or_invalid_data_never_passes(self):
        self.delta["ahead_by"] = None
        self.verify(2, "UNKNOWN")
        self.responses[f"{check.NUGET}/index.json"] = {"versions": ["8.0.0-beta"]}
        self.verify(2, "no stable")
        self.tag["sha"] = "short"
        self.verify(2, "invalid commit")

    def test_network_and_decode_failures(self):
        for failure in (TimeoutError(), OSError(), b"not JSON", {}):
            with self.subTest(failure=failure):
                self.responses[f"{check.API}/releases/latest"] = failure
                self.verify(2, "UNKNOWN")

    def test_gh_only_handles_github(self):
        with patch.object(check.subprocess, "check_output") as cli, patch.object(check, "fetch") as public:
            check.fetch_with_gh(f"{check.API}/releases/latest")
            check.fetch_with_gh(f"{check.NUGET}/index.json")
            cli.assert_called_once_with(
                ["gh", "api", "--hostname", "github.com", "repos/JasperFx/wolverine/releases/latest"],
                timeout=15,
            )
            public.assert_called_once_with(f"{check.NUGET}/index.json")


if __name__ == "__main__":
    unittest.main()
