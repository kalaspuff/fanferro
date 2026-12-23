//! Which messages a filtered redrive or delete takes: by message type, by dead-letter reason.
//!
//! The type of a message is the one its consumer saw, without fetching anything: what fanferro
//! recorded when it dead-lettered the message (`message_type` in `fanferro.dead-letter`), else what
//! the envelopes read from the body (inside an SNS notification too), else the `fanferro.type`
//! attribute. A message none of them gives a type (a foreign message, a damaged one, an offloaded
//! payload without the attribute) has no type and matches no type filter, nor does one that an
//! envelope only the application has may read otherwise. Nothing here fails: a message that cannot
//! be read is one that does not match.
//!
//! Every one of these is the sender's to write, as the type of any message is, so the signature of
//! an SNS notification is not verified: it would not make the type more trustworthy.

use std::collections::BTreeSet;

use bytes::Bytes;

use crate::backend::ReceivedMessage;
use crate::envelope::EnvelopeSet;
use crate::error::{Error, Result};
use crate::transport::sns_notification::{self, SnsMessageKind, SnsUnwrap};
use crate::transport::{decode_inline, is_offloaded};
use crate::types::{AttributeValue, MessageAttributes, WireMessage, reserved};

/// The messages a redrive or a delete takes; the others stay in the queue. With both conditions, a
/// message must meet both.
#[derive(Clone, Debug)]
pub struct MessageFilter {
    /// Messages of one of these types.
    pub types: Option<BTreeSet<String>>,
    /// Messages fanferro dead-lettered for exactly this reason.
    pub reason: Option<String>,
    /// The envelopes that read a message's type.
    pub envelopes: EnvelopeSet,
    /// Whether consumers try an envelope the core does not have after `envelopes`. It may claim any
    /// message none of `envelopes` does, and read a type of its own, so such a message has a type only
    /// when one was recorded: nothing is deleted by guess.
    pub custom_envelopes: bool,
}

impl Default for MessageFilter {
    fn default() -> Self {
        Self { types: None, reason: None, envelopes: EnvelopeSet::default_set(), custom_envelopes: false }
    }
}

impl MessageFilter {
    /// Messages of one of `types`.
    pub fn of_types<T: Into<String>>(types: impl IntoIterator<Item = T>) -> Self {
        Self { types: Some(types.into_iter().map(Into::into).collect()), ..Self::default() }
    }

    /// Refuses a filter without a condition, or with an empty one: such a filter is a mistake (an
    /// unset variable, say), and must not take every message or silently none.
    pub fn validate(&self) -> Result<()> {
        if self.types.is_none() && self.reason.is_none() {
            return Err(Error::validation("a message filter needs types or a reason"));
        }
        if self.types.as_ref().is_some_and(|types| types.is_empty() || types.contains("")) {
            return Err(Error::validation("types must name at least one message type, and no empty one"));
        }
        if self.reason.as_deref() == Some("") {
            return Err(Error::validation("reason must not be empty"));
        }
        Ok(())
    }

    /// Whether the filter takes `message`, and if so the message's type (empty without one).
    pub fn matches(&self, message: &ReceivedMessage) -> Option<String> {
        let recorded = Recorded::of(message);
        if let Some(reason) = &self.reason
            && recorded.reason.as_ref() != Some(reason)
        {
            return None;
        }
        let message_type = recorded.message_type.or_else(|| self.read_type(message));
        match (&self.types, message_type) {
            (Some(types), Some(message_type)) => types.contains(&message_type).then_some(message_type),
            (Some(_), None) => None,
            (None, message_type) => Some(message_type.unwrap_or_default()),
        }
    }

    /// The type a consumer reads from a message, without fetching an offloaded payload.
    fn read_type(&self, message: &ReceivedMessage) -> Option<String> {
        let notification = if sns_notification::may_be_wrapped(&message.attributes) {
            sns_notification::unwrap(&message.body, SnsUnwrap::Auto).ok()?
        } else {
            None
        };
        let (body, mut attributes) = match notification {
            // A subscription confirmation is no application message.
            Some(document) if document.info.kind != SnsMessageKind::Notification => return None,
            Some(document) => (Bytes::from(document.message), document.attributes),
            None => (Bytes::copy_from_slice(message.body.as_bytes()), message.attributes.clone()),
        };
        // The body of an offloaded message is a pointer: only its attributes say what it is.
        let body =
            if is_offloaded(&attributes) { Some(Bytes::new()) } else { decode_inline(body, &mut attributes).ok() };
        let attribute = type_attribute(&attributes);
        let claimed =
            body.and_then(|body| self.envelopes.unwrap_indexed(&WireMessage { body, attributes }).ok().flatten());
        if claimed.is_none() && self.custom_envelopes {
            return None;
        }
        claimed
            .and_then(|(payload, _)| payload.message_type)
            .filter(|message_type| !message_type.is_empty())
            .or(attribute)
    }
}

/// What `fanferro.dead-letter` says about a message.
#[derive(Default)]
struct Recorded {
    reason: Option<String>,
    message_type: Option<String>,
}

impl Recorded {
    fn of(message: &ReceivedMessage) -> Self {
        let Some(info) = message
            .attributes
            .get(reserved::DEAD_LETTER)
            .and_then(AttributeValue::as_text)
            .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
        else {
            return Self::default();
        };
        let text = |name: &str| info.get(name)?.as_str().filter(|text| !text.is_empty()).map(str::to_owned);
        Self { reason: text("reason"), message_type: text("message_type") }
    }
}

fn type_attribute(attributes: &MessageAttributes) -> Option<String> {
    let text = attributes.get(reserved::MESSAGE_TYPE)?.as_text()?;
    (!text.is_empty()).then(|| text.to_owned())
}

#[cfg(test)]
mod tests;
