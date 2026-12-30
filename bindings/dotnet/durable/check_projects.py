"""Build the durable controls from project references and installed SDK packs only."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import xml.etree.ElementTree as xml

ROOT = Path(__file__).resolve().parents[1]
SDK = Path(shutil.which("dotnet")).resolve(strict=True)
BASE = Path("src/Raddle")
DURABLE = Path("durable/Raddle.Durable")
HOSTING = Path("durable/Raddle.Durable.Hosting")
ENTRIES = (Path("durable/AdmissionControls"), Path("durable/InboxControls"))
LOCK = "packages.lock.json"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def project(folder):
    return folder / f"{folder.name}.csproj"


def references(folder):
    doc = xml.parse(ROOT / project(folder))
    require(doc.findtext("PropertyGroup/TargetFramework") == "net10.0"
            and not doc.findall(".//PackageReference"), f"unexpected declarations: {folder}")
    return {(ROOT / folder / ref.attrib["Include"]).resolve().parent.relative_to(ROOT)
            for ref in doc.findall(".//ProjectReference")}


def closure(folder, graph):
    seen = set()
    pending = list(graph[folder])
    while pending:
        child = pending.pop()
        if child not in seen:
            seen.add(child)
            pending.extend(graph[child])
    return seen


def validate(folder, raw, graph):
    data = json.loads(raw)
    require(set(data) == {"version", "dependencies"} and data["version"] == 1, folder)
    frameworks = data["dependencies"]
    require(set(frameworks) == {"net10.0"}, folder)
    nodes = frameworks["net10.0"]
    reachable = closure(folder, graph)
    require(set(nodes) == {p.name.lower() for p in reachable}, f"wrong project closure: {folder}")
    for p in reachable:
        node = nodes[p.name.lower()]
        require(node["type"] == "Project" and set(node) <= {"type", "dependencies"}, p)
        edges = node.get("dependencies", {})
        require(set(edges) == {q.name for q in graph[p]}
                and all(re.fullmatch(r"[0-9., ()\[\]]+", v) for v in edges.values()), p)


def check(entry, graph, locks, generate):
    with tempfile.TemporaryDirectory(dir=os.environ["RUNNER_TEMP"]) as tmp:
        root = Path(tmp)
        for name in ("home", "cache", "tmp", "feed"):
            (root / name).mkdir()
        (root / "feed").chmod(0o555)
        config = xml.fromstring("<configuration><packageSources><clear/></packageSources>"
                                "<fallbackPackageFolders><clear/></fallbackPackageFolders></configuration>")
        xml.SubElement(config.find("packageSources"), "add", key="empty", value=str(root / "feed"))
        xml.ElementTree(config).write(root / "NuGet.Config")
        for name in ("Directory.Build.props", "Directory.Build.targets", "Directory.Packages.props"):
            (root / name).write_text("<Project />")
        shutil.copyfile(ROOT / "global.json", root / "global.json")
        for folder in graph:
            (root / folder).mkdir(parents=True)
            shutil.copyfile(ROOT / project(folder), root / project(folder))
            if not generate:
                (root / folder / LOCK).write_bytes(locks[folder])
                for source in (ROOT / folder).rglob("*.cs"):
                    relative = source.relative_to(ROOT)
                    if not {"bin", "obj"}.intersection(relative.parts):
                        target = root / relative
                        target.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(source, target)

        env = dict(HOME=str(root / "home"), DOTNET_CLI_HOME=str(root / "home"),
                   PATH=str(SDK.parent), DOTNET_ROOT=str(SDK.parent), LANG="C.UTF-8",
                   TMPDIR=str(root / "tmp"), NUGET_PACKAGES=str(root / "cache"),
                   NUGET_HTTP_CACHE_PATH=str(root / "http"), NUGET_SCRATCH=str(root / "scratch"),
                   DOTNET_CLI_TELEMETRY_OPTOUT="1", DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE="1",
                   DOTNET_GENERATE_ASPNET_CERTIFICATE="false", DOTNET_NOLOGO="1")

        def run(*args, capture=False):
            return subprocess.run([SDK, *args], cwd=root, env=env, check=True,
                                  stdout=subprocess.PIPE if capture else None, timeout=180)

        require(run("--version", capture=True).stdout.strip() == b"10.0.114", "wrong SDK")
        mode = ("--use-lock-file", "--force-evaluate") if generate else ("--locked-mode", "--force")
        run("restore", project(entry), "--configfile", "NuGet.Config", "--no-http-cache",
            "--disable-build-servers", "-p:Configuration=Release", "-p:NuGetAudit=false", *mode)
        if not generate:
            run("build", project(entry), "-c", "Release", "--no-restore", "--disable-build-servers")
        for folder in graph:
            assets = json.loads((root / folder / "obj/project.assets.json").read_bytes())
            libraries = assets["libraries"]
            require({Path(p) for p in assets["project"]["restore"]["sources"]} == {root / "feed"}
                    and [Path(p) for p in assets["packageFolders"]] == [root / "cache"]
                    and all(v["type"] == "project" for v in libraries.values())
                    and {k.split("/")[0] for k in libraries} == {p.name for p in closure(folder, graph)}
                    and not assets["project"]["frameworks"]["net10.0"].get("downloadDependencies"), folder)
            raw = (root / folder / LOCK).read_bytes()
            validate(folder, raw, graph)
            if generate:
                locks.setdefault(folder, raw)
            require(raw == locks[folder], f"lock changed: {folder}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generate", action="store_true")
    generate = parser.parse_args().generate
    folders = (BASE, DURABLE, HOSTING, *ENTRIES)
    locks = {p: (ROOT / p / LOCK).read_bytes() for p in folders if (ROOT / p / LOCK).exists()}
    require(set(locks) == ({BASE} if generate else set(folders)), "unexpected sibling lock set")
    refs = {p: references(p) for p in folders}
    graphs = {entry: {p: refs[p] for p in closure(entry, refs) | {entry}} for entry in ENTRIES}
    require(set().union(*graphs.values()) == set(folders), "unreachable project")
    if generate:
        fresh = {}
        for entry, graph in graphs.items():
            check(entry, graph, fresh, True)
        require(json.loads(fresh[BASE]) == json.loads(locks[BASE]), "base lock graph changed")
        locks.update({p: fresh[p] for p in folders[1:]})
    for entry, graph in graphs.items():
        check(entry, graph, locks, False)
    if generate:
        print("DURABLE_LOCKS " + json.dumps({str(p / LOCK): locks[p].decode() for p in folders[1:]}))


if __name__ == "__main__":
    main()
