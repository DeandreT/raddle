"""Report upstream metadata drift. Never update the assessment or run upstream code."""

import argparse
import http.client
import json
import re
import subprocess
import sys
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

API = "https://api.github.com/repos/JasperFx/wolverine"
WEB = "https://github.com/JasperFx/wolverine"
NUGET = "https://api.nuget.org/v3-flatcontainer/wolverinefx"
BASELINE = Path(__file__).with_name("wolverine.json")


def fetch(url):
    with urllib.request.urlopen(url, timeout=15) as response:
        return response.read()


def fetch_with_gh(url):
    if url.startswith(API + "/"):
        return subprocess.check_output(
            ["gh", "api", "--hostname", "github.com", url.removeprefix("https://api.github.com/")],
            timeout=15,
        )
    return fetch(url)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def version(text):
    require(re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", text), "unknown version")
    return tuple(map(int, text.split(".")))


def sha(value):
    require(re.fullmatch("[0-9a-f]{40}", value), "invalid commit")
    return value


def newest_package(packages):
    require(isinstance(packages, list), "invalid package list")
    stable = [p for p in packages
              if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+-[0-9A-Za-z.-]+", p)]
    require(stable, "no stable WolverineFx package")
    return max(stable, key=version)


def tag_version(tag):
    number = re.sub("^[vV]", "", tag)
    version(number)
    return number


def tag_commit(get, tag):
    obj = get(f"{API}/git/ref/tags/{tag}")["object"]
    if obj["type"] == "tag":
        obj = get(f"{API}/git/tags/{sha(obj['sha'])}")["object"]
    require(obj["type"] == "commit", "tag does not resolve to a commit")
    return sha(obj["sha"])


def package_commit(fetch_bytes, number):
    data = fetch_bytes(f"{NUGET}/{number}/wolverinefx.nuspec")
    meta = ET.fromstring(data).find("{*}metadata")
    require(meta is not None and meta.findtext("{*}id") == "WolverineFx"
            and meta.findtext("{*}version") == number, "unexpected NuGet identity")
    repo = meta.find("{*}repository")
    require(repo is not None and repo.get("type") == "git" and re.fullmatch(
        r"https?://github\.com/jasperfx/wolverine(?:\.git)?/?",
        repo.get("url", "").lower()), "unexpected NuGet source")
    return sha(repo.get("commit", ""))


def compare(base, head):
    return f"{WEB}/compare/{base}...{head}"


def main_delta(get, source, observed):
    obj = get(f"{API}/git/ref/heads/main")["object"]
    require(obj["type"] == "commit", "invalid main ref")
    main = sha(obj["sha"])
    delta = get(f"{API}/compare/{source}...{main}?per_page=1")
    ahead, behind = delta["ahead_by"], delta["behind_by"]
    require(all(type(n) is int and n >= 0 for n in (ahead, behind))
            and (source == main) == (ahead == behind == 0), "invalid main comparison")
    print(f"Unreleased main: {main}; {ahead} main-only, {behind} release-only commits")
    print(compare(source, main))
    if main != observed:
        print(f"Main changed since observation: {compare(observed, main)}")


def report(pin, fetch_bytes=fetch):
    def get(url):
        return json.loads(fetch_bytes(url))

    target = pin["target"]
    recorded = version(tag_version(target["tag"]))
    previous = sha(target["commit"])
    assessed = pin["last_assessed"]
    version(assessed["version"])
    print(f"Recorded target: {target['tag']} at {previous}")
    print(f"Last assessed: V{assessed['version']} at {sha(assessed['commit'])}"
          f" — {assessed['scope']}. This check never verifies parity.")

    # Historical tags include V7.36.1 for release V3.6.1. Do not sort all tags.
    latest = get(f"{API}/releases/latest")
    tag, release_id = latest["tag_name"], latest["id"]
    number = tag_version(tag)
    require(latest["draft"] is False and latest["prerelease"] is False
            and type(release_id) is int and release_id > 0, "invalid stable release metadata")
    source = tag_commit(get, tag)
    print(f"GitHub: {tag} at {source} (release {release_id})")
    print(f"Changes since assessment: {compare(assessed['commit'], source)}")
    if (number, source) != (assessed["version"], assessed["commit"]):
        print("Assessment is stale for this release. Review behavior and evidence.")
    problems = []
    declared = latest["target_commitish"]
    require(isinstance(declared, str) and declared, "missing release target")
    if re.fullmatch("[0-9a-f]{40}", declared) and declared != source:
        problems.append("release target and tag commits differ")
    if version(number) != recorded:
        problems.append("new stable release" if version(number) > recorded else "release regressed")
        print(f"Release changes: {compare(previous, source)}")
        if tag_commit(get, target["tag"]) != previous:
            problems.append("recorded tag moved")
    elif tag != target["tag"] or source != previous or release_id != target["release_id"]:
        problems.append("recorded release moved or was replaced")

    package = newest_package(get(f"{NUGET}/index.json")["versions"])
    print(f"NuGet: WolverineFx {package}")
    if package != number:
        problems.append("GitHub and NuGet versions differ")
    commit = package_commit(fetch_bytes, package)
    print(f"NuGet source: {commit}")
    if commit != source:
        problems.append("package and tag commits differ")
    for problem in problems:
        print(f"DRIFT: {problem}")
    if not problems:
        print("Stable target metadata matches.")

    main_delta(get, source, sha(pin["observed_main"]))
    return int(bool(problems))


def run(path=BASELINE, fetch_bytes=fetch):
    try:
        return report(json.loads(path.read_bytes()), fetch_bytes)
    except (OSError, subprocess.SubprocessError, http.client.HTTPException, ET.ParseError, ValueError, KeyError,
            TypeError, AttributeError) as error:
        print(f"UNKNOWN: {type(error).__name__}: {error}")
        return 2


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gh", action="store_true", help="use gh api for GitHub reads")
    sys.exit(run(fetch_bytes=fetch_with_gh if parser.parse_args().gh else fetch))
