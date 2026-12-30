using System.Runtime.InteropServices;

namespace Raddle.Interop;

// The source project uses normal assembly-relative probing. The assembly overload
// bypasses SetDllImportResolver, so resolving the first import cannot recurse.
internal static partial class NativeMethods
{
    private static nint LoadImage() => NativeLibrary.Load(Library, typeof(NativeMethods).Assembly, null);
}
