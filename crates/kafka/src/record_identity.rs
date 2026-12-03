use uuid::{Uuid, uuid};

// Wolverine V6.62.0 KafkaRecordIdentity namespace and name layout. This UUID
// identifies custody, not a principal, and the namespace must remain stable.
const NAMESPACE: Uuid = uuid!("04c92654-fb88-491a-a00f-3935b5dc8935");

pub(crate) struct RecordIdentity {
    prefix: Vec<u8>,
}

impl RecordIdentity {
    pub(crate) fn new(broker: &str, tenant: &str, group: &str) -> Self {
        let mut prefix = Vec::new();
        for component in [broker, tenant, group] {
            append_component(&mut prefix, component);
        }
        Self { prefix }
    }

    pub(crate) fn id_for(&self, topic: &str, partition: i32, offset: i64) -> Uuid {
        let mut name = self.prefix.clone();
        append_component(&mut name, topic);
        name.extend_from_slice(&partition.to_be_bytes());
        name.extend_from_slice(&offset.to_be_bytes());
        Uuid::new_v5(&NAMESPACE, &name)
    }
}

fn append_component(name: &mut Vec<u8>, value: &str) {
    // Each component has already been bounded at its configuration boundary.
    name.extend_from_slice(&(value.len() as u32).to_be_bytes());
    name.extend_from_slice(value.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn position_uuid_matches_the_pinned_layout_and_separates_scopes() {
        let record = RecordIdentity::new("archive", "tenant-é", "group");
        let expected = uuid!("d418cf22-acf7-5ce0-bc7c-5f3ed9f86d9b");
        assert_eq!(record.id_for("orders", 2, 7), expected);
        assert_eq!(
            RecordIdentity::new("kafka", "", "orders-group").id_for("orders", 2, 7),
            uuid!("596c30fc-ab92-58d6-9efa-2b89fccfba87")
        );
        for other in [
            RecordIdentity::new("other", "tenant-é", "group").id_for("orders", 2, 7),
            RecordIdentity::new("archive", "other", "group").id_for("orders", 2, 7),
            RecordIdentity::new("archive", "tenant-é", "other").id_for("orders", 2, 7),
            record.id_for("other", 2, 7),
            record.id_for("orders", 3, 7),
            record.id_for("orders", 2, 8),
        ] {
            assert_ne!(other, expected);
        }
        assert_ne!(
            RecordIdentity::new("archive", "tenant-é", "ab").id_for("c", 2, 7),
            RecordIdentity::new("archive", "tenant-é", "a").id_for("bc", 2, 7)
        );
    }
}
