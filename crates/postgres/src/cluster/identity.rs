use chrono::{DateTime, Utc};
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use super::{Cluster, ClusterError, LEADER_AGENT, Node};

/// An application's stable, descriptive identity across fencing incarnations.
#[derive(Clone, Debug)]
pub struct NodeIdentity {
    id: Uuid,
    control_uri: String,
    version: String,
}

impl NodeIdentity {
    /// Defines a stable ID, a public control URI of up to 500 ASCII bytes, and
    /// a version label. Credentials do not belong in the advertised address.
    pub fn new(id: Uuid, control_uri: &str, version: &str) -> Result<Self, ClusterError> {
        if id.is_nil()
            || control_uri.len() > 500
            || !control_uri.is_ascii()
            || control_uri.bytes().any(|byte| !byte.is_ascii_graphic())
            || version.is_empty()
            || version.len() > 64
            || version.chars().any(char::is_control)
        {
            return Err(ClusterError::Invalid("invalid node identity"));
        }
        let uri = url::Url::parse(control_uri)
            .map_err(|_| ClusterError::Invalid("invalid node control URI"))?;
        if !uri.username().is_empty() || uri.password().is_some() {
            return Err(ClusterError::Invalid("node control URI carries userinfo"));
        }
        Ok(Self {
            id,
            control_uri: control_uri.into(),
            version: version.into(),
        })
    }
}

/// Persisted node details. None of these fields confers control authority.
#[derive(Debug, PartialEq, Eq)]
pub struct NodeRecord {
    /// Application-assigned logical ID.
    pub id: Uuid,
    /// Database-assigned number retained across incarnations.
    pub number: i64,
    /// Most recently registered display label.
    pub label: String,
    /// Most recently registered capabilities.
    pub roles: Vec<String>,
    /// Advertised address, not an authenticated route.
    pub control_uri: String,
    /// Most recently registered application version.
    pub version: String,
    /// Current live incarnation, if registered.
    pub active_instance: Option<Uuid>,
}

/// Live node and assignment diagnostics observed at one PostgreSQL snapshot.
#[derive(Debug, sqlx::FromRow)]
pub struct NodeDiagnostic {
    /// Stable logical ID for an identified node, or the live incarnation for a legacy registration.
    pub id: Uuid,
    /// Persisted assigned number. Legacy registrations do not have one.
    pub number: Option<i64>,
    /// Application-provided display label.
    pub label: String,
    /// Start of this incarnation, according to the database.
    pub started: DateTime<Utc>,
    /// Last heartbeat, according to the database.
    pub last_health_check: DateTime<Utc>,
    /// Names of currently leased agents, including leadership when assigned.
    pub active_agents: Vec<String>,
}

impl NodeDiagnostic {
    /// Whether the node held the live leader lease in this snapshot.
    pub fn is_leader(&self) -> bool {
        self.active_agents.iter().any(|agent| agent == LEADER_AGENT)
    }
}

impl Cluster {
    /// Reads all live members and their live assignments for this namespace.
    /// The configured membership bound and database operation deadlines apply.
    /// This read supplies no control or fencing authority.
    pub async fn diagnostic_nodes(&self) -> Result<Vec<NodeDiagnostic>, ClusterError> {
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            sqlx::query("SET TRANSACTION READ ONLY")
                .execute(&mut *tx)
                .await?;
            self.deadlines(&mut tx).await?;
            // Use one statement snapshot and clock for membership and agent leases.
            let nodes = sqlx::query_as(
                "SELECT COALESCE(m.node_id, m.instance) AS id, p.node_number AS number,
                        m.label, m.registered_at AS started, m.heartbeat_at AS last_health_check,
                        ARRAY(SELECT a.name FROM raddle_cluster_agents a
                              WHERE a.namespace = m.namespace AND a.owner = m.instance
                                AND a.lease_until > statement_timestamp()
                              ORDER BY a.name) AS active_agents
                 FROM raddle_cluster_members m
                 LEFT JOIN raddle_cluster_node_profiles p
                   ON p.namespace = m.namespace AND p.node_id = m.node_id
                 WHERE m.namespace = $1 AND m.expires_at > statement_timestamp()
                 ORDER BY p.node_number NULLS LAST, m.instance
                 LIMIT $2",
            )
            .bind(&self.options.namespace)
            .bind(i64::from(self.options.max_members))
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(nodes)
        })
        .await
    }

    /// Clears the inactive namespace's node records, assignment owners and pins.
    /// Use when retiring a Balanced deployment before starting in Solo mode.
    /// A live member refuses the entire operation. Agent definitions and
    /// fence counters remain so no old capability can regain authority.
    pub async fn clear_inactive_node_records(&self) -> Result<(), ClusterError> {
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            let namespace = &self.options.namespace;
            let live: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                    SELECT 1 FROM raddle_cluster_members
                    WHERE namespace=$1 AND expires_at>clock_timestamp()
                 )",
            )
            .bind(namespace)
            .fetch_one(&mut *tx)
            .await?;
            if live {
                return Err(ClusterError::LiveMembers);
            }
            sqlx::query(
                "UPDATE raddle_cluster_agents
                 SET owner=NULL,lease_until=NULL,pinned_node=NULL,pinned_owner=NULL
                 WHERE namespace=$1 AND (owner IS NOT NULL OR pinned_node IS NOT NULL)",
            )
            .bind(namespace)
            .execute(&mut *tx)
            .await?;
            // Retirement also clears pins retained solely in authority.
            sqlx::query(
                "UPDATE raddle_cluster_agent_authority a
                 SET owner=NULL,lease_until=NULL,pinned_node=NULL
                 WHERE a.namespace=$1 AND (a.owner IS NOT NULL OR a.pinned_node IS NOT NULL)
                   AND NOT EXISTS (
                       SELECT 1 FROM raddle_cluster_agents p
                       WHERE p.namespace=a.namespace AND p.name=a.name
                   )",
            )
            .bind(namespace)
            .execute(&mut *tx)
            .await?;
            self.reconnect_agents(&mut tx).await?;
            sqlx::query("DELETE FROM raddle_cluster_members WHERE namespace=$1")
                .bind(namespace)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM raddle_cluster_node_profiles WHERE namespace=$1")
                .bind(namespace)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    /// Registers a fresh incarnation for a described node. A live incarnation
    /// cannot be replaced. After ejection or departure the number is reused,
    /// but prior capabilities never renew or regain an assignment automatically.
    pub async fn register_identified(
        &self,
        identity: &NodeIdentity,
        label: &str,
        roles: &[&str],
    ) -> Result<Node, ClusterError> {
        self.register_member(label, roles, super::MemberMode::Serving, Some(identity))
            .await
    }

    /// Reads the persisted details independently of the member's live state.
    pub async fn node_record(&self, id: Uuid) -> Result<Option<NodeRecord>, ClusterError> {
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            let row = sqlx::query(
                "SELECT p.node_number,p.label,p.roles,p.control_uri,p.version,m.instance
                 FROM raddle_cluster_node_profiles p
                 LEFT JOIN raddle_cluster_members m ON m.namespace=p.namespace
                    AND m.node_id=p.node_id AND m.expires_at>clock_timestamp()
                 WHERE p.namespace=$1 AND p.node_id=$2",
            )
            .bind(&self.options.namespace)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
            tx.commit().await?;
            row.map(|row| {
                Ok(NodeRecord {
                    id,
                    number: row.try_get("node_number")?,
                    label: row.try_get("label")?,
                    roles: row.try_get("roles")?,
                    control_uri: row.try_get("control_uri")?,
                    version: row.try_get("version")?,
                    active_instance: row.try_get("instance")?,
                })
            })
            .transpose()
        })
        .await
    }

    pub(super) async fn write_identity(
        &self,
        tx: &mut PgConnection,
        identity: &NodeIdentity,
        label: &str,
        roles: &[String],
        node: &Node,
        ttl: i64,
    ) -> Result<(), ClusterError> {
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM raddle_cluster_members WHERE namespace=$1 AND node_id=$2)",
        )
        .bind(&node.namespace)
        .bind(identity.id)
        .fetch_one(&mut *tx)
        .await?;
        if active {
            return Err(ClusterError::NodeAlreadyRegistered);
        }
        sqlx::query(
            "INSERT INTO raddle_cluster_node_profiles(namespace,node_id,label,roles,control_uri,version)
             VALUES($1,$2,$3,$4,$5,$6)
             ON CONFLICT(namespace,node_id) DO UPDATE SET label=EXCLUDED.label,roles=EXCLUDED.roles,
                control_uri=EXCLUDED.control_uri,version=EXCLUDED.version",
        )
        .bind(&node.namespace).bind(identity.id).bind(label).bind(roles)
        .bind(&identity.control_uri).bind(&identity.version)
        .execute(&mut *tx).await?;
        sqlx::query(
            "WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS now),
             member AS (
                 INSERT INTO raddle_cluster_members
                     (namespace,instance,node_id,label,roles,registered_at,heartbeat_at,expires_at)
                 SELECT $1,$2,$3,$4,$5,now,now,now+$6::bigint*interval '1 millisecond' FROM instant
                 RETURNING namespace,instance,label,registered_at
             )
             INSERT INTO raddle_cluster_node_events(namespace,instance,label,kind,recorded_at)
             SELECT namespace,instance,label,'registered',registered_at FROM member",
        )
        .bind(&node.namespace)
        .bind(node.instance)
        .bind(identity.id)
        .bind(label)
        .bind(roles)
        .bind(ttl)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE raddle_cluster_agents
             SET pinned_owner=CASE WHEN required_role=ANY($4::text[]) THEN $3::uuid END,
                 owner=NULL,lease_until=NULL
             WHERE namespace=$1 AND pinned_node=$2",
        )
        .bind(&node.namespace)
        .bind(identity.id)
        .bind(node.instance)
        .bind(roles)
        .execute(tx)
        .await?;
        Ok(())
    }
}
