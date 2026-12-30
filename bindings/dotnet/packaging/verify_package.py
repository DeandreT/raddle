"""Promote a reviewed SDK pack result into a new, local-only directory feed."""

import argparse
import hashlib
import io
import os
from pathlib import Path
import re
import subprocess
import xml.etree.ElementTree as xml
import zipfile

PACKAGE = "Raddle.0.1.0-local.1.nupkg"
DLL = "lib/net10.0/Raddle.dll"
SO = "runtimes/linux-x64/native/libraddle_native.so"
HEADER = Path(__file__).resolve().parents[1] / "native/include/raddle.h"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def verify(archive, managed, native):
    with zipfile.ZipFile(io.BytesIO(archive)) as package:
        names = package.namelist()
        props, = [n for n in names if re.fullmatch(
            r"package/services/metadata/core-properties/[0-9a-fA-F]+\.psmdcp", n
        )]
        expected = {DLL, SO, "Raddle.nuspec", props, "[Content_Types].xml", "_rels/.rels"}
        require(len(names) == len(expected) and set(names) == expected, "unexpected package members")
        require(package.testzip() is None, "corrupt package")
        spec = xml.fromstring(package.read("Raddle.nuspec")).find("{*}metadata")
        require(spec.findtext("{*}id") == "Raddle"
                and spec.findtext("{*}version") == "0.1.0-local.1"
                and not spec.findall(".//{*}dependency"), "wrong NuGet identity or dependencies")
        dll, so = package.read(DLL), package.read(SO)
    require(digest(dll) == managed and digest(so) == native, "unapproved Release product")
    # AssemblyMetadataAttribute encodes the two short UTF-8 strings as SerStrings.
    key = b"Raddle.Native.linux-x64.v1"
    binding = b"\x01\x00" + bytes([len(key)]) + key + b"\x40" + native.encode() + b"\x00\x00"
    require(dll.startswith(b"MZ") and dll.count(binding) == 1, "managed/native ABI binding mismatch")
    require(so[:7] == b"\x7fELF\x02\x01\x01" and so[16:20] == b"\x03\x00\x3e\x00",
            "expected a Linux x86-64 ELF shared library")
    return so


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("native", type=Path)
    parser.add_argument("managed_sha256")
    parser.add_argument("native_sha256")
    parser.add_argument("feed", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    require(args.package.name == PACKAGE and args.native.name == Path(SO).name, "product names")
    archive = args.package.read_bytes()
    so = verify(archive, args.managed_sha256, args.native_sha256)
    require(args.native.read_bytes() == so, "wrong native input")
    dynamic = subprocess.check_output(
        ["/usr/bin/readelf", "-dW", args.native.resolve(strict=True)],
        text=True, timeout=30, env={"LC_ALL": "C"},
    )
    require(re.search(r"\(NEEDED\).*\[libc\.so\.6\]", dynamic)
            and not re.search(r"\((?:RPATH|RUNPATH)\)|musl", dynamic),
            "expected glibc linux-x64 without embedded search paths")
    expected = set(re.findall(r"\b(raddle_v1_\w+)\(", HEADER.read_text()))
    symbols = subprocess.check_output(
        ["/usr/bin/nm", "-D", "--defined-only", "--format=posix", args.native.resolve(strict=True)],
        text=True, timeout=30, env={"LC_ALL": "C"},
    )
    exports = {line.split()[0]: line.split()[1] for line in symbols.splitlines()}
    require(len(expected) == 10 and exports == dict.fromkeys(expected, "T") and args.native.read_bytes() == so,
            "native exports disagree with raddle.h")
    args.feed.mkdir(mode=0o700)
    target = args.feed / PACKAGE
    with target.open("xb") as stream:
        stream.write(archive)
    require(target.read_bytes() == archive, "local feed readback mismatch")
    print(f"{digest(archive)}  {target}")


if __name__ == "__main__":
    main()
