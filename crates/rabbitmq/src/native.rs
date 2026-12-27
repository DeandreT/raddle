use lapin::BasicProperties;
use lapin::types::{AMQPValue, FieldTable};

const BODY_BYTES: usize = 1_048_576;
const HEADER_BYTES: usize = 64 * 1024;
const HEADER_FIELDS: usize = 32;
#[cfg(feature = "wolverine-interop")]
pub(crate) const INTEROP_HEADER_FIELDS: usize = 64;

pub(crate) fn within_limits(body: &[u8], properties: &BasicProperties) -> bool {
    within_field_limit(body, properties, HEADER_FIELDS)
}

#[cfg(feature = "wolverine-interop")]
pub(crate) fn within_interop_limits(body: &[u8], properties: &BasicProperties) -> bool {
    within_field_limit(body, properties, INTEROP_HEADER_FIELDS)
}

fn within_field_limit(body: &[u8], properties: &BasicProperties, max_fields: usize) -> bool {
    let mut budget = HEADER_BYTES;
    body.len() <= BODY_BYTES
        && properties
            .headers()
            .as_ref()
            .is_none_or(|headers| table(headers, 0, &mut budget, max_fields))
}

fn charge(budget: &mut usize, bytes: usize) -> bool {
    let Some(left) = budget.checked_sub(bytes) else {
        return false;
    };
    *budget = left;
    true
}

fn table(fields: &FieldTable, depth: usize, budget: &mut usize, max_fields: usize) -> bool {
    depth <= 4
        && fields.inner().len() <= max_fields
        && fields.inner().iter().all(|(name, value)| {
            let length = name.as_str().len();
            (1..=64).contains(&length)
                && charge(budget, length + 1)
                && field(value, depth, budget, max_fields)
        })
}

fn field(value: &AMQPValue, depth: usize, budget: &mut usize, max_fields: usize) -> bool {
    charge(budget, 8)
        && match value {
            AMQPValue::ShortString(text) => charge(budget, text.as_str().len()),
            AMQPValue::LongString(text) => charge(budget, text.as_bytes().len()),
            AMQPValue::ByteArray(bytes) => charge(budget, bytes.as_slice().len()),
            AMQPValue::FieldTable(nested) => table(nested, depth + 1, budget, max_fields),
            AMQPValue::FieldArray(array) => {
                depth < 4
                    && array.as_slice().len() <= max_fields
                    && array
                        .as_slice()
                        .iter()
                        .all(|member| field(member, depth + 1, budget, max_fields))
            }
            _ => true,
        }
}
