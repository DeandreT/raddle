"""Restore and publish the standalone consumer with only an SDK and a sealed local feed."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import xml.etree.ElementTree as xml
import zipfile

SOURCE = Path(__file__).resolve().parent
PACKAGE = "Raddle.0.1.0-local.1.nupkg"
NATIVE = "libraddle_native.so"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk_host", type=Path)
    parser.add_argument("feed", type=Path)
    parser.add_argument("package_sha256")
    parser.add_argument("workspace", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    host = args.sdk_host.resolve(strict=True)
    feed = args.feed.resolve(strict=True)
    package = feed / PACKAGE
    require(list(feed.iterdir()) == [package] and not package.is_symlink(), "expected one package")
    raw = package.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == args.package_sha256, "unexpected local package")
    work = args.workspace.resolve()
    work.mkdir(mode=0o700)
    home, cache, temp, publish = (work / n for n in ("home", "packages", "tmp", "publish"))
    for directory in (home, cache, temp):
        directory.mkdir()
    env = {
        "HOME": str(home), "DOTNET_CLI_HOME": str(home), "TMPDIR": str(temp),
        "PATH": str(host.parent), "DOTNET_ROOT": str(host.parent), "LANG": "C.UTF-8",
        "NUGET_PACKAGES": str(cache), "NUGET_HTTP_CACHE_PATH": str(home / "http"),
        "DOTNET_CLI_TELEMETRY_OPTOUT": "1", "DOTNET_NOLOGO": "1",
        "DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE": "1", "DOTNET_SKIP_FIRST_TIME_EXPERIENCE": "1",
        "DOTNET_CLI_DO_NOT_USE_MSBUILD_SERVER": "1", "DOTNET_EnableDiagnostics": "0",
    }
    shutil.copyfile(SOURCE.parent / "global.json", work / "global.json")
    for name in ("Smoke.csproj", "Program.cs"):
        shutil.copyfile(SOURCE / "Consumer" / name, work / name)
    for name in ("Directory.Build.props", "Directory.Build.targets", "Directory.Packages.props"):
        (work / name).write_text("<Project />")
    config = xml.fromstring(
        "<configuration><packageSources><clear/></packageSources>"
        "<fallbackPackageFolders><clear/></fallbackPackageFolders></configuration>"
    )
    xml.SubElement(config.find("packageSources"), "add", key="local", value=str(feed))
    xml.ElementTree(config).write(work / "NuGet.Config")

    def run(*argv, capture=False):
        return subprocess.run(
            [host, *argv], env=env, cwd=work, stdin=subprocess.DEVNULL,
            text=True, capture_output=capture, check=not capture, timeout=120,
        )

    require(run("--version", capture=True).stdout.strip() == "10.0.114", "wrong SDK")
    restore = ("restore", "Smoke.csproj", "--configfile", "NuGet.Config", "--no-http-cache",
               "--packages", cache, "-p:NuGetAudit=false", "-p:Configuration=Release")
    run(*restore)
    lock = work / "packages.lock.json"
    lock_bytes = lock.read_bytes()
    run(*restore, "--locked-mode", "--force")
    require(lock.read_bytes() == lock_bytes, "consumer lock changed")
    assets = json.loads((work / "obj/project.assets.json").read_bytes())
    require(set(assets["project"]["restore"]["sources"]) == {str(feed)}, "unexpected restore source")
    require([Path(p) for p in assets["packageFolders"]] == [cache], "unexpected package fallback")
    library, = assets["libraries"].items()
    require(library[0] == "Raddle/0.1.0-local.1" and library[1]["type"] == "package"
            and library[1]["sha512"] == base64.b64encode(hashlib.sha512(raw).digest()).decode(),
            "restored package identity mismatch")
    run("publish", "Smoke.csproj", "-c", "Release", "-r", "linux-x64", "--no-self-contained",
        "--no-restore", "--disable-build-servers", "-o", publish)
    native = publish / NATIVE
    require(package.read_bytes() == raw and list(publish.rglob(NATIVE)) == [native], "asset selection")
    with zipfile.ZipFile(package) as archive:
        for path, member in ((native, "runtimes/linux-x64/native/" + NATIVE),
                             (publish / "Raddle.dll", "lib/net10.0/Raddle.dll")):
            require(not path.is_symlink() and path.read_bytes() == archive.read(member),
                    f"published asset mismatch: {path.name}")

    def smoke(code, message):
        result = run("exec", publish / "Smoke.dll", capture=True)
        require(result.returncode == code and message in (result.stderr if code else result.stdout),
                f"unexpected consumer outcome: {result.returncode} {result.stdout} {result.stderr}")
        print((result.stderr if code else result.stdout).strip())

    smoke(0, "Raddle linux-x64 typed round trip passed.")
    # Remove only the publish directory entry. Never modify a possibly hard-linked cache file.
    saved = work / "original.so"
    native.rename(saved)
    try:
        smoke(2, "Missing Raddle linux-x64 asset")
        with native.open("xb") as wrong:
            wrong.write(b"incompatible fixture")
        smoke(2, "Raddle linux-x64 ABI v1 digest mismatch")
    finally:
        saved.replace(native)
    require(package.read_bytes() == raw, "feed changed")


if __name__ == "__main__":
    main()
