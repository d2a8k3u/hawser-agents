use crate::canonical::{self, Canonical};
use crate::history::Message;

pub fn request(
    instructions: &Canonical,
    model: &Canonical,
    tools: &Canonical,
    messages: &[Message],
) -> String {
    let messages: Vec<Canonical> = messages.iter().map(Message::neutral).collect();
    canonical::object(&[
        ("instructions", instructions.as_str()),
        ("messages", canonical::array_of(&messages).as_str()),
        ("model", model.as_str()),
        ("tools", tools.as_str()),
    ])
    .into()
}
