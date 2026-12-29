//! Arbitration happens only after the transaction has produced its candidate answer.
use super::*;

struct Arbitration<'a> {
    policy: &'a ReplayPolicy,
    key: ResponseKey,
    hash: [u8; 32],
}

impl Arbitration<'_> {
    async fn winner(&self) -> Result<Option<Response>, Problem> {
        match http_responses::lookup(&self.policy.store, &self.key, &self.hash)
            .await
            .map_err(store_error)?
        {
            None => Ok(None),
            Some(ClaimResult::Replay(answer)) => replayed(answer).map(Some),
            Some(ClaimResult::Mismatch) => Err(Problem::new(StatusCode::UNPROCESSABLE_ENTITY)),
            Some(ClaimResult::InFlight) => Err(Problem::new(StatusCode::CONFLICT)),
            _ => Err(Problem::internal()),
        }
    }

    async fn resolve(
        &self,
        context: &mut EndpointContext,
        failure: Result<Response, Problem>,
    ) -> Result<Response, Problem> {
        context.response_headers.clear();
        if let Some(scope) = context.scope.take() {
            scope.rollback().await.map_err(store_error)?;
        }
        // Never use a losing (possibly aborted) transaction's snapshot.
        match self.winner().await? {
            Some(response) => Ok(response),
            None => failure,
        }
    }
}

pub(super) async fn execute<E: Endpoint>(
    endpoint: &E,
    contract: &EndpointContract,
    policy: &ReplayPolicy,
    context: &mut EndpointContext,
    mut bound: E::Input,
    required: Option<&RequiredEntity<E::Input>>,
    hash: [u8; 32],
) -> Result<Response, Problem> {
    let key = replay_key(contract, context, policy)?.ok_or_else(Problem::internal)?;
    let arbitration = Arbitration { policy, key, hash };
    if let Some(response) = arbitration.winner().await? {
        return Ok(response);
    }
    context.scope = Some(policy.store.begin().await.map_err(store_error)?);
    if let Some(required) = required {
        match (required.lookup)(context, &mut bound).await {
            Ok(true) => {}
            Ok(false) => {
                return arbitration
                    .resolve(context, Ok(required.on_missing.response()))
                    .await;
            }
            Err(problem) => return arbitration.resolve(context, Err(problem)).await,
        }
    }
    if let Validation::Reject(problem) = endpoint.validate(context, &bound).await {
        return arbitration.resolve(context, Err(problem)).await;
    }
    let candidate = async {
        let mut output = endpoint
            .handle(context, bound)
            .await
            .map_err(|error| endpoint.map_error(error))?;
        endpoint.after(context, &mut output).await?;
        let EndpointResponse::Json(value) = output.response else {
            return Err(Problem::internal());
        };
        if !output.effects.is_empty() {
            return Err(Problem::invalid("inline effects are not transactional"));
        }
        // Only failure of the resource serializer yields an unanswered claim.
        // A successful but oversize/invalid representation is still a refusal.
        let Ok(bytes) = serde_json::to_vec(&value) else {
            return Ok(None);
        };
        let mut response = Response::new(Body::from(bytes));
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
            .headers_mut()
            .extend(context.response_headers.clone());
        let (response, stored) = capture_response(response).await?;
        Ok(Some((response, stored)))
    }
    .await;
    let candidate = match candidate {
        Ok(answer) => answer,
        Err(failure) => return arbitration.resolve(context, Err(failure)).await,
    };
    let expires =
        Utc::now() + chrono::Duration::from_std(policy.ttl).map_err(|_| Problem::internal())?;
    let claim = tokio::time::timeout(
        Duration::from_secs(5),
        http_responses::claim_at_commit(context.scope()?, &arbitration.key, &hash, expires),
    )
    .await;
    let claim = match claim {
        Ok(Ok(Some(claim))) => claim,
        Ok(Ok(None)) => {
            return arbitration
                .resolve(context, Err(Problem::new(StatusCode::CONFLICT)))
                .await;
        }
        _ => {
            return arbitration
                .resolve(context, Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE)))
                .await;
        }
    };
    let mut scope = context.scope.take().ok_or_else(Problem::internal)?;
    if let Some((_, answer)) = &candidate {
        http_responses::complete(&mut scope, &claim, answer)
            .await
            .map_err(store_error)?;
    } else {
        context.response_headers.clear();
    }
    // Past this point neither an uncertain commit nor an after-commit fault
    // can be converted into a winner replay or a compensating release.
    scope.commit(Utc::now()).await.map_err(store_error)?;
    let hook = endpoint.after_commit(context).await;
    let Some((response, _)) = candidate else {
        context.response_headers.clear();
        return Err(Problem::internal());
    };
    hook?;
    Ok(response)
}
