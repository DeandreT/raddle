use raddle_azure_blob::{Condition, Container, Error as BlobError};

use crate::{Authority, Error, Payload, Put, Store, Tenant, Token, token::Record};

/// Immutable claim checks in a preprovisioned Azure Blob container.
#[derive(Clone)]
pub struct AzureBlob {
    container: Container,
    authority: Authority,
}

impl AzureBlob {
    /// Uses an application-selected container and stable claim authority.
    /// Configure native lifecycle rules independently to preserve the full
    /// retention and replay window. This adapter never creates a container.
    pub fn new(container: Container, authority: Authority) -> Self {
        Self {
            container,
            authority,
        }
    }

    fn name(&self, tenant: &Tenant, token: &Token, record: &Record) -> Result<String, Error> {
        Ok(format!(
            "raddle/claim-v1/{}/{}",
            self.authority.namespace(tenant)?,
            token.name(record)
        ))
    }

    async fn read(&self, name: &str, record: Record) -> Result<Payload, Error> {
        let blob = self
            .container
            .get(name)
            .await
            .map_err(classify)?
            .ok_or_else(|| record.missing())?;
        if blob.content_type != record.content_type {
            return Err(Error::Corrupt);
        }
        record.payload(blob.bytes)
    }
}

impl Store for AzureBlob {
    async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
        let (token, record) = self.authority.issue(tenant, put)?;
        let name = self.name(tenant, &token, &record)?;
        match self
            .container
            .put(&name, put.bytes, put.content_type, Condition::Absent)
            .await
        {
            Ok(_) => Ok(token),
            Err(BlobError::Conflict) => {
                self.read(&name, record).await?;
                Ok(token)
            }
            Err(error) => Err(classify(error)),
        }
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        let record = self.authority.verify(tenant, token)?;
        self.read(&self.name(tenant, token, &record)?, record).await
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        let record = self.authority.verify(tenant, token)?;
        self.container
            .delete(&self.name(tenant, token, &record)?, None)
            .await
            .map_err(classify)?;
        Ok(())
    }
}

fn classify(error: BlobError) -> Error {
    match error {
        BlobError::Invalid => Error::Invalid,
        BlobError::Content => Error::Corrupt,
        BlobError::Uncertain => Error::Uncertain,
        _ => Error::Rejected,
    }
}
