use fe2o3_amqp_management::response::Response;
use fe2o3_amqp_types::primitives::OrderedMap;

use crate::{
    administration::{RuleDescription, RuleProperties},
    amqp::management_constants,
};

type Rules = Vec<OrderedMap<String, RuleDescription>>;
type EnumerateRulesResponseBody = OrderedMap<String, Rules>;

pub(crate) struct EnumerateRulesResponse {
    rules: Vec<RuleProperties>,
}

impl EnumerateRulesResponse {
    pub fn into_get_rules_response(self) -> Vec<RuleProperties> {
        self.rules
    }
}

impl Response for EnumerateRulesResponse {
    const STATUS_CODE: u16 = 200;

    type Body = Option<EnumerateRulesResponseBody>;

    type Error = super::ManagementError;

    fn from_message(
        mut message: fe2o3_amqp_types::messaging::Message<Self::Body>,
    ) -> Result<Self, Self::Error> {
        match Self::verify_status_code(&mut message) {
            Ok(_) => Self::decode_message(message),
            Err(Self::Error::Status(status)) if status.code.0.get() == 204 => {
                Ok(Self { rules: Vec::new() })
            }
            Err(error) => Err(error),
        }
    }

    fn decode_message(
        message: fe2o3_amqp_types::messaging::Message<Self::Body>,
    ) -> Result<Self, Self::Error> {
        let rules = message
            .body
            .ok_or(Self::Error::DecodeError(None))?
            .swap_remove(management_constants::properties::RULES)
            .ok_or(Self::Error::DecodeError(None))?;
        let rules = rules
            .into_iter()
            .map(|mut entry| {
                entry
                    .swap_remove(management_constants::properties::RULE_DESCRIPTION)
                    .map(RuleProperties::from)
                    .ok_or(Self::Error::DecodeError(None))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { rules })
    }
}
