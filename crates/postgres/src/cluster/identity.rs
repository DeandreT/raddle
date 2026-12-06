use sqlx::{PgConnection, Row};
use uuid::Uuid;

use super::{Cluster, ClusterError, Node};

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

impl Cluster {
    /// Clears the inactive namespace's node records and assignment owners.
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
                "UPDATE raddle_cluster_agents SET owner=NULL,lease_until=NULL
                 WHERE namespace=$1 AND owner IS NOT NULL",
            )
            .bind(namespace)
            .execute(&mut *tx)
            .await?;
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
        .execute(tx)
        .await?;
        Ok(())
    }
}
