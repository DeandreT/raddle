using System;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Raddle.Interop;

internal enum NativeStatus : int
{
    Ok = 0,
    Invalid = -1,
    Stale = -2,
    Full = -3,
    Pending = -4,
    Closed = -5,
    NoRoute = -6,
    Handler = -7,
    Cancelled = -8,
    Busy = -9,
    Internal = -10,
    Duplicate = -11,
    Reply = -12,
    Timeout = -13,
}

// All pointer lifetimes are limited to the generated call. Keep length-bearing
// imports private: the caller cannot claim more bytes than its span provides.
internal static partial class NativeMethods
{
    private const string Library = "raddle_native";
    private const string CreateExport = "raddle_v1_create";
    private const string SubmitExport = "raddle_v1_submit";
    private const string TakeExport = "raddle_v1_take";
    private const string DeliveryExport = "raddle_v1_delivery";
    private const string CompleteExport = "raddle_v1_complete";
    private const string ResultExport = "raddle_v1_result";
    private const string CancelExport = "raddle_v1_cancel";
    private const string ReleaseExport = "raddle_v1_release";
    private const string StopExport = "raddle_v1_stop";
    private const string CloseExport = "raddle_v1_close";

    private static readonly Lazy<nint> NativeImage = new(LoadCompatibleImage);

    static NativeMethods()
    {
        NativeLibrary.SetDllImportResolver(
            typeof(NativeMethods).Assembly,
            (name, _, _) => name == Library ? NativeImage.Value : 0
        );
    }

    private static nint LoadCompatibleImage()
    {
        string[] exports =
        [
            CreateExport,
            SubmitExport,
            TakeExport,
            DeliveryExport,
            CompleteExport,
            ResultExport,
            CancelExport,
            ReleaseExport,
            StopExport,
            CloseExport,
        ];
        nint image = LoadImage();
        foreach (string symbol in exports)
        {
            if (!NativeLibrary.TryGetExport(image, symbol, out _))
            {
                NativeLibrary.Free(image);
                throw new BadImageFormatException($"Raddle ABI v1 missing {symbol}.");
            }
        }
        return image; // Keep the verified image alive for all hosts and cached imports.
    }

    internal static long Create(ReadOnlySpan<byte> config)
    {
        _ = NativeImage.Value;
        return CreateCore(config, (uint)config.Length);
    }

    internal static long Submit(long host, ReadOnlySpan<byte> message) =>
        SubmitCore(host, message, (uint)message.Length);

    internal static long Delivery(long host, long id, Span<byte> output) =>
        DeliveryCore(host, id, output, (uint)output.Length);

    internal static long Complete(long host, long id, NativeStatus status, ReadOnlySpan<byte> reply) =>
        CompleteCore(host, id, (int)status, reply, (uint)reply.Length);

    internal static long Result(long host, long id, Span<byte> output) =>
        ResultCore(host, id, output, (uint)output.Length);

    [LibraryImport(Library, EntryPoint = CreateExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long CreateCore(ReadOnlySpan<byte> data, uint length);

    [LibraryImport(Library, EntryPoint = SubmitExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long SubmitCore(long host, ReadOnlySpan<byte> data, uint length);

    [LibraryImport(Library, EntryPoint = TakeExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Take(long host);

    [LibraryImport(Library, EntryPoint = DeliveryExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long DeliveryCore(long host, long id, Span<byte> output, uint capacity);

    [LibraryImport(Library, EntryPoint = CompleteExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long CompleteCore(
        long host,
        long id,
        int status,
        ReadOnlySpan<byte> data,
        uint length
    );

    [LibraryImport(Library, EntryPoint = ResultExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long ResultCore(long host, long id, Span<byte> output, uint capacity);

    [LibraryImport(Library, EntryPoint = CancelExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Cancel(long host, long id);

    [LibraryImport(Library, EntryPoint = ReleaseExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Release(long host, long id);

    [LibraryImport(Library, EntryPoint = StopExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Stop(long host);

    [LibraryImport(Library, EntryPoint = CloseExport)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Close(long host);
}
