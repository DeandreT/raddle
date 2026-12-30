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

    internal static long Create(ReadOnlySpan<byte> config) => CreateCore(config, (uint)config.Length);

    internal static long Submit(long host, ReadOnlySpan<byte> message) =>
        SubmitCore(host, message, (uint)message.Length);

    internal static long Delivery(long host, long id, Span<byte> output) =>
        DeliveryCore(host, id, output, (uint)output.Length);

    internal static long Complete(long host, long id, NativeStatus status, ReadOnlySpan<byte> reply) =>
        CompleteCore(host, id, (int)status, reply, (uint)reply.Length);

    internal static long Result(long host, long id, Span<byte> output) =>
        ResultCore(host, id, output, (uint)output.Length);

    [LibraryImport(Library, EntryPoint = "raddle_v1_create")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long CreateCore(ReadOnlySpan<byte> data, uint length);

    [LibraryImport(Library, EntryPoint = "raddle_v1_submit")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long SubmitCore(long host, ReadOnlySpan<byte> data, uint length);

    [LibraryImport(Library, EntryPoint = "raddle_v1_take")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Take(long host);

    [LibraryImport(Library, EntryPoint = "raddle_v1_delivery")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long DeliveryCore(long host, long id, Span<byte> output, uint capacity);

    [LibraryImport(Library, EntryPoint = "raddle_v1_complete")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long CompleteCore(
        long host,
        long id,
        int status,
        ReadOnlySpan<byte> data,
        uint length
    );

    [LibraryImport(Library, EntryPoint = "raddle_v1_result")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial long ResultCore(long host, long id, Span<byte> output, uint capacity);

    [LibraryImport(Library, EntryPoint = "raddle_v1_cancel")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Cancel(long host, long id);

    [LibraryImport(Library, EntryPoint = "raddle_v1_release")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Release(long host, long id);

    [LibraryImport(Library, EntryPoint = "raddle_v1_stop")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Stop(long host);

    [LibraryImport(Library, EntryPoint = "raddle_v1_close")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial long Close(long host);
}
