use std::ffi::OsString;
use std::io::{self, Write};

use super::NativeApiBuilder;

impl NativeApiBuilder {
    /// Runs the application-owned `openapi` command over already mounted
    /// native endpoints. Pass the arguments after `openapi`. This command
    /// neither builds the HTTP listener nor starts persistence or transports.
    ///
    /// `--list` lists the available document names. `--document NAME` selects
    /// `all` (the default), `unversioned`, or `version:<version>`. `--route TEXT`
    /// keeps paths containing the text, case-insensitively, and their reachable
    /// schemas. `--output PATH` writes JSON to a file instead of `stdout` (`-`
    /// still writes to `stdout`). Independently mounted Axum routes are outside
    /// this builder's registrations and are not included.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid arguments, an unknown document, an unmatched
    /// route filter, or an output failure.
    pub fn run_openapi_command(
        &self,
        args: impl IntoIterator<Item = OsString>,
        mut stdout: impl Write,
    ) -> io::Result<()> {
        let mut args = args.into_iter();
        let mut list = false;
        let mut document = None;
        let mut route = None;
        let mut output = None;
        while let Some(flag) = args.next() {
            match flag.to_str() {
                Some("--list") => list = true,
                Some("--document") => document = Some(text_value(args.next(), "--document")?),
                Some("--route") => route = Some(text_value(args.next(), "--route")?),
                Some("--output") => {
                    output =
                        Some(args.next().filter(|path| !path.is_empty()).ok_or_else(|| {
                            invalid_argument("--output requires a file path or -")
                        })?);
                }
                _ => return Err(invalid_argument("unknown OpenAPI command argument")),
            }
        }

        if list {
            if document.is_some() || route.is_some() || output.is_some() {
                return Err(invalid_argument(
                    "--list cannot be combined with export options",
                ));
            }
            for name in self.offline_document_names() {
                writeln!(stdout, "{name}")?;
            }
            return stdout.flush();
        }

        let specification =
            self.offline_specification(document.as_deref().unwrap_or("all"), route.as_deref())?;
        let mut json = serde_json::to_vec_pretty(&specification).map_err(io::Error::other)?;
        json.push(b'\n');
        if let Some(path) = output.filter(|path| path != "-") {
            std::fs::write(path, json)
        } else {
            stdout.write_all(&json)?;
            stdout.flush()
        }
    }
}

fn text_value(value: Option<OsString>, flag: &str) -> io::Result<String> {
    value
        .and_then(|value| value.into_string().ok())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid_argument(format!("{flag} requires a nonempty UTF-8 value")))
}

fn invalid_argument(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}
