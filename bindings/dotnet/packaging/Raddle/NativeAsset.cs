using System.Reflection;
using System.Runtime.InteropServices;
using System.Security.Cryptography;

namespace Raddle.Interop;

// Select the package image. Shared NativeMethods validates and caches it.
internal static partial class NativeMethods
{
    private const string Asset = "libraddle_native.so";

    private static nint LoadImage()
    {
        if (!OperatingSystem.IsLinux() || RuntimeInformation.ProcessArchitecture != Architecture.X64
            || RuntimeInformation.RuntimeIdentifier != "linux-x64")
            throw new PlatformNotSupportedException(
                $"Raddle requires linux-x64; current RID is {RuntimeInformation.RuntimeIdentifier}."
            );

        string root = AppContext.BaseDirectory;
        string flat = Path.Combine(root, Asset);
        string nested = Path.Combine(root, "runtimes", "linux-x64", "native", Asset);
        if (File.Exists(flat) && File.Exists(nested))
            throw new BadImageFormatException("Ambiguous Raddle linux-x64 native assets.");
        string path = File.Exists(flat) ? flat : nested;
        if (!File.Exists(path))
            throw new DllNotFoundException($"Missing Raddle linux-x64 asset {Asset} under {root}.");

        string? expected = typeof(NativeMethods).Assembly
            .GetCustomAttributes<AssemblyMetadataAttribute>()
            .Single(item => item.Key == "Raddle.Native.linux-x64.v1").Value;
        using var file = File.OpenRead(path);
        if (Convert.ToHexStringLower(SHA256.HashData(file)) != expected)
            throw new BadImageFormatException($"Raddle linux-x64 ABI v1 digest mismatch: {path}.");

        return NativeLibrary.Load(path);
    }
}
