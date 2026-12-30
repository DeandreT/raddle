//! Producer-only defaults from Wolverine 7.4.4 / Dekaf 1.32.1.

use super::{ClientConfig, ClientSettings, Error, Limits};

// Resolve each spelling in isolation: librdkafka otherwise accepts the last
// setter, and the Rust config map does not preserve the caller's write order.
fn option(
    native: &mut ClientConfig,
    name: &str,
    aliases: &[&str],
    default: &str,
) -> Result<String, Error> {
    let mut selected = None;
    for key in std::iter::once(name).chain(aliases.iter().copied()) {
        let Some(value) = native.get(key) else {
            continue;
        };
        let normalized = if name == "linger.ms" {
            // The native getter rounds doubles to six significant digits.
            value
                .parse::<f64>()
                .ok()
                .filter(|ms| ms.is_finite() && *ms >= 0.0)
                .ok_or(Error::Configuration)?
                .to_string()
        } else {
            ClientConfig::new()
                .set(key, value)
                .create_native_config()
                .and_then(|config| config.get(name))
                .map_err(|_| Error::Configuration)?
        };
        if selected.as_ref().is_some_and(|prior| prior != &normalized) {
            return Err(Error::Configuration);
        }
        selected = Some(normalized);
        native.remove(key);
    }
    let value = selected.unwrap_or_else(|| default.to_owned());
    native.set(name, &value);
    Ok(value)
}

impl ClientSettings {
    pub(crate) fn v7_producer_config(
        native: ClientConfig,
        limits: Limits,
    ) -> Result<ClientConfig, Error> {
        // The ordinary client constructor sets a shared five-second socket cap.
        // Here the producer uses the request timeout unless explicitly configured.
        let socket = native.get("socket.timeout.ms").map(str::to_owned);
        let settings = Self::try_new(native, limits)?;
        let mut native = settings.confirmed_producer_options()?;
        settings.bound_producer_queue(&mut native);

        let idempotent = option(&mut native, "enable.idempotence", &[], "true")? == "true";
        let acks = option(
            &mut native,
            "acks",
            &[
                "request.required.acks",
                "topic.acks",
                "topic.request.required.acks",
            ],
            "all",
        )?;
        let retries = option(
            &mut native,
            "retries",
            &["message.send.max.retries"],
            "2147483647",
        )?
        .parse::<i32>()
        .map_err(|_| Error::Configuration)?;
        let in_flight = option(
            &mut native,
            "max.in.flight.requests.per.connection",
            &["max.in.flight"],
            if idempotent { "5" } else { "100" },
        )?
        .parse::<i32>()
        .map_err(|_| Error::Configuration)?;
        // Every Publisher promises all-ISR receipts, even with idempotence disabled.
        if !matches!(acks.as_str(), "-1" | "all") || (idempotent && (retries == 0 || in_flight > 5))
        {
            return Err(Error::Configuration);
        }
        option(
            &mut native,
            "partitioner",
            &["topic.partitioner"],
            "murmur2_random",
        )?;
        option(&mut native, "batch.size", &[], "1048576")?;
        let linger = option(&mut native, "linger.ms", &["queue.buffering.max.ms"], "0")?
            .parse::<f64>()
            .map_err(|_| Error::Configuration)?;

        let explicit_request = native.get("request.timeout.ms").is_some()
            || native.get("topic.request.timeout.ms").is_some();
        let request = option(
            &mut native,
            "request.timeout.ms",
            &["topic.request.timeout.ms"],
            "15000",
        )?
        .parse::<u32>()
        .map_err(|_| Error::Configuration)?;
        // The SDK's socket range is narrower than the broker ack timeout range.
        native.set(
            "socket.timeout.ms",
            socket.unwrap_or_else(|| request.clamp(10, 300_000).to_string()),
        );
        // Dekaf grows the implicit delivery window only when neither timeout
        // was supplied. Round up for librdkafka's fractional millisecond linger.
        let minimum = f64::from(request) + linger.ceil();
        let default_delivery = if explicit_request {
            120_000.0
        } else {
            minimum.max(120_000.0)
        };
        let delivery = option(
            &mut native,
            "message.timeout.ms",
            &[
                "delivery.timeout.ms",
                "topic.message.timeout.ms",
                "topic.delivery.timeout.ms",
            ],
            &default_delivery.to_string(),
        )?;
        if delivery.parse::<f64>().map_err(|_| Error::Configuration)? < minimum {
            return Err(Error::Configuration);
        }
        Ok(native)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn options(values: &[(&str, &str)]) -> ClientConfig {
        let mut native = ClientConfig::new();
        native
            .set("bootstrap.servers", "127.0.0.1:9092")
            .set("security.protocol", "plaintext");
        for &(key, value) in values {
            native.set(key, value);
        }
        native
    }

    fn check(values: &[(&str, &str)], expected: &[(&str, &str)]) {
        let config =
            ClientSettings::v7_producer_config(options(values), Limits::default()).unwrap();
        let native = config.create_native_config().unwrap();
        for &(key, value) in expected {
            assert_eq!(native.get(key).unwrap(), value, "{key}");
        }
    }

    #[test]
    fn confirmed_sends_require_successful_delivery_reports() {
        const KEY: &str = "delivery.report.only.error";
        for value in ["true", "TrUe", "t", "T", "1"] {
            assert!(
                matches!(
                    ClientSettings::v7_producer_config(options(&[(KEY, value)]), Limits::default()),
                    Err(Error::Configuration)
                ),
                "{value}"
            );
        }
        check(&[], &[(KEY, "false")]);
        for value in ["false", "FaLsE", "f", "F", "0"] {
            check(&[(KEY, value)], &[(KEY, "false")]);
        }
    }

    #[test]
    fn native_defaults_are_isolated_from_ordinary_publishers() {
        check(
            &[],
            &[
                ("enable.idempotence", "true"),
                ("request.required.acks", "-1"),
                ("message.send.max.retries", "2147483647"),
                ("max.in.flight.requests.per.connection", "5"),
                ("partitioner", "murmur2_random"),
                ("queue.buffering.max.ms", "0"),
                ("batch.size", "1048576"),
                ("batch.num.messages", "10000"),
                ("socket.timeout.ms", "15000"),
                ("request.timeout.ms", "15000"),
                ("message.timeout.ms", "120000"),
                ("allow.auto.create.topics", "false"),
                ("queue.buffering.max.messages", "128"),
            ],
        );
        let ordinary = ClientSettings::try_new(options(&[]), Limits::default())
            .unwrap()
            .producer_config()
            .unwrap()
            .create_native_config()
            .unwrap();
        for (key, expected) in [
            ("enable.idempotence", "false"),
            ("partitioner", "consistent_random"),
            ("queue.buffering.max.ms", "250"),
            ("batch.num.messages", "100"),
            ("max.in.flight.requests.per.connection", "1"),
            ("message.timeout.ms", "60000"),
            ("socket.timeout.ms", "5000"),
        ] {
            assert_eq!(ordinary.get(key).unwrap(), expected, "{key}");
        }
    }

    #[test]
    fn compatible_native_aliases_and_explicit_opt_out_survive_resolution() {
        check(
            &[
                ("enable.idempotence", "T"),
                ("topic.acks", "ALL"),
                ("request.required.acks", "-1"),
                ("max.in.flight", "0x3"),
                ("max.in.flight.requests.per.connection", "3"),
                ("message.send.max.retries", "7"),
                ("topic.partitioner", "consistent_random"),
                ("batch.size", "16384"),
                ("batch.num.messages", "8"),
                ("queue.buffering.max.ms", "2.5"),
                ("linger.ms", "2.50"),
                ("topic.request.timeout.ms", "2000"),
                ("socket.timeout.ms", "3000"),
                ("topic.delivery.timeout.ms", "2003"),
                ("message.timeout.ms", "2003"),
            ],
            &[
                ("enable.idempotence", "true"),
                ("acks", "-1"),
                ("max.in.flight", "3"),
                ("retries", "7"),
                ("partitioner", "consistent_random"),
                ("batch.size", "16384"),
                ("batch.num.messages", "8"),
                ("linger.ms", "2.5"),
                ("request.timeout.ms", "2000"),
                ("socket.timeout.ms", "3000"),
                ("delivery.timeout.ms", "2003"),
            ],
        );
        check(
            &[("enable.idempotence", "false"), ("retries", "0")],
            &[
                ("enable.idempotence", "false"),
                ("retries", "0"),
                ("max.in.flight", "100"),
                ("acks", "-1"),
                ("partitioner", "murmur2_random"),
            ],
        );
        check(
            &[("linger.ms", "110000")],
            &[("message.timeout.ms", "125000")],
        );
        check(
            &[("request.timeout.ms", "5")],
            &[("request.timeout.ms", "5"), ("socket.timeout.ms", "10")],
        );
    }

    #[test]
    fn conflicting_delivery_settings_fail_before_connecting() {
        for values in [
            &[("topic.request.required.acks", "1")][..],
            &[("acks", "all"), ("topic.acks", "0")],
            &[("retries", "0")],
            &[("max.in.flight", "6")],
            &[("retries", "3"), ("message.send.max.retries", "4")],
            &[
                ("partitioner", "consistent"),
                ("topic.partitioner", "random"),
            ],
            &[("linger.ms", "1"), ("queue.buffering.max.ms", "2")],
            &[
                ("request.timeout.ms", "10"),
                ("topic.request.timeout.ms", "20"),
            ],
            &[
                ("delivery.timeout.ms", "19000"),
                ("topic.message.timeout.ms", "20000"),
            ],
            &[("message.timeout.ms", "15000"), ("linger.ms", "0.1")],
            &[("request.timeout.ms", "120001")],
            &[("enable.idempotence", "false"), ("acks", "1")],
        ] {
            assert!(
                matches!(
                    ClientSettings::v7_producer_config(options(values), Limits::default()),
                    Err(Error::Configuration)
                ),
                "{values:?}"
            );
        }
    }
}
