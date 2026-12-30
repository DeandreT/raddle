# Local Raddle NuGet package

`linux-x64` (glibc, framework-dependent .NET 10) is the sole candidate RID.
Run the published consumer before recording coverage. Keep the RID result
separate from #5. Other architectures, musl, Windows, macOS, Native AOT,
trimming, single-file and self-contained deployment have no coverage here.
Each additional RID needs its own native build, loader checks and published run.

## Producer inputs

Use an isolated, clean source snapshot and fresh output directories. The
package contains the public bridge and its native implementation. Hosting,
examples and test projects stay outside the package. No registry push.

1. Bind an approved `libraddle_native.so` from the locked Linux x64 Release
   build of `../native/Cargo.toml` to its source tree, toolchain, build receipt
   and SHA-256. Require the same native sources, path dependencies, ABI header
   and lock as the reviewed bridge. Check the ELF dependencies, libc baseline,
   search paths and all ten v1 exports before accepting the build. Obtain this
   product under separate producer custody; the interoperability runner
   disposes its private target. Never take a library from a prior `target/`.
2. Build `Raddle/Raddle.csproj` using the pinned SDK in `../global.json`
   (10.0.114). This compiles the four explicit bridge sources plus the package
   `Raddle/NativeAsset.cs`. The project excludes the development loader
   `../src/Raddle/Interop/NativeAsset.cs`. Shared `NativeMethods.cs` validates
   all ten exports and binds every import to the selected image. The plain
   bridge DLL lacks package digest verification and cannot substitute for
   this build. Supply the approved lower-case digest as `RaddleNativeSha256`.
   For a build profile with no property switches, supply this exact generated
   input in the isolated snapshot as `Raddle/NativeBinding.props`, replacing
   `DIGEST` with the reviewed 64 hex characters:

   ```xml
   <Project><PropertyGroup><RaddleNativeSha256>DIGEST</RaddleNativeSha256></PropertyGroup></Project>
   ```

   Include that file in the snapshot inventory. No native binary is needed
   for managed compilation. Bind `Raddle.dll` to the Release build receipt,
   managed source hashes and digest input. The package verifier requires the
   embedded binding and both independently supplied output hashes.
3. Pack with the matching SDK, a fresh private staging directory and the
   exact managed build output at `TargetPath`. For a separated managed
   build, use its verified DLL in a fresh matching producer tree with the
   same locked restore and `bin/Release/net10.0/Raddle.dll` layout. Keep
   staging outside the feed. Native and managed paths must remain immutable
   through verification.

The following is the producer protocol from this directory. `empty_config`
is a private NuGet configuration with cleared package sources and fallback
folders. Use an empty package cache and isolate the SDK home. `native` is the
absolute reviewed library path. `native_sha` and `managed_sha` come from
independently reviewed build receipts. Set `managed_sha` after the build.

```sh
dotnet restore Raddle/Raddle.csproj --locked-mode --configfile "$empty_config" -p:NuGetAudit=false
dotnet build Raddle/Raddle.csproj -c Release --no-restore -p:RaddleNativeSha256="$native_sha"
dotnet pack Raddle/Raddle.csproj -c Release --no-build --no-restore -o "$stage" \
  -p:RaddleNativePath="$native" -p:RaddleNativeSha256="$native_sha" -p:RaddleManagedSha256="$managed_sha"
python3 -I -B -S verify_package.py "$stage/Raddle.0.1.0-local.1.nupkg" \
  "$native" "$managed_sha" "$native_sha" "$feed"
```

The producer verifier uses Python 3.10+ and GNU `nm` and `readelf`. It checks the local
version, exact archive inventory, ELF type and machine, v1 functions,
embedded digest and product bytes before creating a new feed. The two
payload paths are `lib/net10.0/Raddle.dll` and
`runtimes/linux-x64/native/libraddle_native.so`. Reject a mismatched
receipt, missing member, extra payload or stale package. Never reuse a feed
or cache for another pair under the same local version.

## Consumer proof

Use a clean Linux x64 environment with SDK 10.0.114, its framework runtime,
Python 3.10+ for orchestration and the approved local feed. No Rust toolchain,
native build tree, `nm`, external service or network source is needed. The
consumer inputs are `Consumer/Smoke.csproj`, `Consumer/Program.cs`,
`../global.json` and `smoke.py`. Preserve their relative paths. `sdk_host`
is the absolute SDK `dotnet` executable; `package_sha` is the reviewed
archive digest from the producer. `work` must not exist.

```sh
python3 -I -B -S smoke.py "$sdk_host" "$feed" "$package_sha" "$work"
```

The harness creates an isolated home and cache, generates a feed-only
configuration, restores the exact package version, freezes its generated
content hash and restores again in locked mode. It checks the resolved
source, cache and package SHA-512, publishes Release for `linux-x64` without
restore, and compares both published assets with the archive. NuGet and the
SDK supply the library; the application has one `PackageReference` and no
project references or copy steps.

Require a zero exit for the typed `example.lookup` v1 → `example.found` v2
round trip through Rust, one delivery, the published image path and joined
disposal. Separate processes must exit 2 with specific diagnostics when the
published library is absent or replaced by incompatible bytes. The package
loader checks the digest before loading. Shared validation checks the complete
versioned export set before host creation. Identical names alone cannot establish calling
conventions; the reviewed native digest binds those to the build. Treat
the application directory as trusted and immutable during execution.

Record the build identities, archive digest, SDK and runtime versions, RID,
OS/libc, restore graph, asset hashes and each process outcome. A successful
pack alone establishes no runtime coverage. After verified handback, remove
only released private staging, feed, cache and consumer outputs.
