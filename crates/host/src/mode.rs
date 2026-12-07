/// Admission policy for framework-owned messaging services.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeMode {
    /// Hosts messaging services and may participate in distributed coordination.
    #[default]
    Balanced,
    /// Hosts local messaging services without distributed coordination.
    Solo,
    /// Hosts application services without messaging.
    MediatorOnly,
    /// Request-driven messaging with inline external sends.
    Serverless,
    /// Request-driven messaging with an explicitly triggered durability pass.
    ServerlessWithOutbox,
    /// Participates only in explicitly assigned PostgreSQL versioned views.
    /// Managed messaging, recurring services and leadership are disabled.
    ProjectionWarmup,
}

impl RuntimeMode {
    /// Whether managed queues, listeners, and background durability are allowed.
    pub fn starts_messaging_services(self) -> bool {
        matches!(self, Self::Balanced | Self::Solo)
    }

    /// Whether services may register members and coordinate with peers.
    pub fn starts_cluster_services(self) -> bool {
        self == Self::Balanced
    }
}
