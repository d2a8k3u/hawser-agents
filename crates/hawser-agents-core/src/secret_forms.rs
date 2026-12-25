use std::ops::Range;

use crate::encoding::{HexCase, push_base64, push_hex, push_percent, push_url_safe};
use crate::protocol::SECRET_VALUE_MIN_BYTES;
use crate::redact::{UNICODE_ESCAPE_PREFIX, escapes_normalized, is_json_escaped, json_string_body};

const DELETE: char = '\u{7f}';
const BYTE_BITS: usize = 8;
const BASE64_CHAR_BITS: usize = 6;
const BASE64_ALIGNMENTS: usize = 3;
const UNRESERVED_PUNCTUATION: &[u8] = b"-._~";
const URI_COMPONENT_PUNCTUATION: &[u8] = b"-_.!~*'()";
const TYPICAL_TEXT_BYTES_PER_SECRET_BYTE: usize = 9;
const TYPICAL_BASE64_ROUNDING_BYTES: usize = 12;
const TYPICAL_FORMS_PER_SECRET: usize = 9;

pub(crate) struct Form {
    pub(crate) name: Option<usize>,
    pub(crate) range: Range<usize>,
}

#[derive(Default)]
pub(crate) struct NamedText {
    pub(crate) names: Vec<String>,
    pub(crate) text: Vec<u8>,
}

pub(crate) struct SecretForms {
    pub(crate) named_text: NamedText,
    pub(crate) decoded: Vec<Form>,
    pub(crate) in_json: Vec<Form>,
    pub(crate) half_escaped: Vec<Form>,
}

pub(crate) fn derive(named_values: Vec<(String, String)>) -> SecretForms {
    let (names, values): (Vec<String>, Vec<String>) = named_values
        .into_iter()
        .filter(|(_, value)| !value.is_empty())
        .unzip();
    let mut derivation = Derivation::of_literals(&values);
    derivation.add_hex(&values);
    derivation.add_base64(&values);
    derivation.add_percent(&values);
    derivation.add_json(&values);
    derivation.add_half_escaped(&values);
    let Derivation {
        mut text,
        decoded,
        escaped_in_json,
        half_escaped,
    } = derivation;
    let in_json = in_json(&text, &decoded, escaped_in_json);
    text.shrink_to_fit();
    SecretForms {
        named_text: NamedText { names, text },
        decoded,
        in_json,
        half_escaped,
    }
}

struct Derivation {
    text: Vec<u8>,
    decoded: Vec<Form>,
    escaped_in_json: Vec<Form>,
    half_escaped: Vec<Form>,
}

impl Derivation {
    fn of_literals(values: &[String]) -> Derivation {
        let secret_bytes: usize = values.iter().map(String::len).sum();
        let typical_text_bytes = TYPICAL_TEXT_BYTES_PER_SECRET_BYTE * secret_bytes
            + TYPICAL_BASE64_ROUNDING_BYTES * values.len();
        let mut derivation = Derivation {
            text: Vec::with_capacity(typical_text_bytes),
            decoded: Vec::with_capacity(TYPICAL_FORMS_PER_SECRET * values.len()),
            escaped_in_json: Vec::new(),
            half_escaped: Vec::new(),
        };
        for (secret, value) in values.iter().enumerate() {
            let literal = derivation.append(|text| text.extend_from_slice(value.as_bytes()));
            derivation.add(secret, literal);
        }
        derivation
    }

    fn literal(&self, secret: usize) -> Range<usize> {
        self.decoded[secret].range.clone()
    }

    fn append(&mut self, encode: impl FnOnce(&mut Vec<u8>)) -> Range<usize> {
        let start = self.text.len();
        encode(&mut self.text);
        start..self.text.len()
    }

    fn add(&mut self, secret: usize, range: Range<usize>) {
        self.decoded.push(Form {
            name: Some(secret),
            range,
        });
    }

    fn add_hex(&mut self, values: &[String]) {
        for case in [HexCase::Lower, HexCase::Upper] {
            for (secret, value) in values.iter().enumerate() {
                let hex = self.append(|text| push_hex(text, value.as_bytes(), case));
                self.add(secret, hex);
            }
        }
    }

    fn add_base64(&mut self, values: &[String]) {
        let mut document = Vec::new();
        for bytes_before in 0..BASE64_ALIGNMENTS {
            for (secret, value) in values.iter().enumerate() {
                document.clear();
                document.resize(bytes_before, 0);
                document.extend_from_slice(value.as_bytes());
                let standard = self.append(|text| push_base64(text, &document));
                self.add_base64_parts(secret, standard.clone(), bytes_before, value.len());
                let standard_text = &self.text[standard.clone()];
                if standard_text.iter().copied().any(is_replaced_in_url_safe) {
                    let url_safe = self.append(|text| push_url_safe(text, standard));
                    self.add_base64_parts(secret, url_safe, bytes_before, value.len());
                }
            }
        }
    }

    fn add_base64_parts(
        &mut self,
        secret: usize,
        padded: Range<usize>,
        bytes_before: usize,
        value_bytes: usize,
    ) {
        let chars_with_other_bits = (BYTE_BITS * bytes_before).div_ceil(BASE64_CHAR_BITS);
        let value_end_bit = BYTE_BITS * (bytes_before + value_bytes);
        let of_value_only =
            padded.start + chars_with_other_bits..padded.start + value_end_bit / BASE64_CHAR_BITS;
        self.add(secret, of_value_only.clone());
        if bytes_before > 0 {
            return;
        }
        let unpadded = padded.start..padded.start + value_end_bit.div_ceil(BASE64_CHAR_BITS);
        if unpadded != of_value_only {
            self.add(secret, unpadded.clone());
        }
        if padded != unpadded {
            self.add(secret, padded);
        }
    }

    fn add_percent(&mut self, values: &[String]) {
        for (secret, value) in values.iter().enumerate() {
            let bytes = value.as_bytes();
            if bytes.iter().copied().all(is_unreserved) {
                continue;
            }
            let unreserved_kept = self.append(|text| push_percent(text, bytes, is_unreserved));
            self.add(secret, unreserved_kept);
            let keeps_more = bytes
                .iter()
                .any(|&byte| is_uri_component(byte) && !is_unreserved(byte));
            let encodes_some = !bytes.iter().copied().all(is_uri_component);
            if keeps_more && encodes_some {
                let uri_component = self.append(|text| push_percent(text, bytes, is_uri_component));
                self.add(secret, uri_component);
            }
        }
    }

    fn add_json(&mut self, values: &[String]) {
        for (secret, value) in values.iter().enumerate() {
            let minimal = value
                .bytes()
                .any(is_json_escaped)
                .then(|| json_string_body(value));
            if let Some(minimal) = &minimal {
                let range = self.append(|text| text.extend_from_slice(minimal.as_bytes()));
                self.add(secret, range.clone());
                self.add_in_json(secret, self.literal(secret), range.clone());
                self.add_escaped_twice(secret, minimal, range);
            }
            let least_escaped = minimal.as_deref().unwrap_or(value);
            if least_escaped.chars().all(is_printed_by_ascii_json) {
                continue;
            }
            let ascii = ascii_json(least_escaped);
            let range = self.append(|text| text.extend_from_slice(ascii.as_bytes()));
            self.add(secret, range.clone());
            self.add_escaped_twice(secret, &ascii, range);
        }
    }

    fn add_escaped_twice(&mut self, secret: usize, json_form: &str, range: Range<usize>) {
        let body = json_string_body(json_form);
        let body = self.append(|text| text.extend_from_slice(body.as_bytes()));
        self.add_in_json(secret, range, body);
    }

    fn add_half_escaped(&mut self, values: &[String]) {
        for (secret, value) in values.iter().enumerate() {
            if !value.bytes().any(is_json_escaped) {
                continue;
            }
            let literal = self.literal(secret);
            self.half_escaped.push(Form {
                name: Some(secret),
                range: literal,
            });
            let written_unescaped = escapes_normalized(value);
            let is_another_text = written_unescaped != *value;
            if is_another_text && written_unescaped.len() >= SECRET_VALUE_MIN_BYTES {
                let range =
                    self.append(|text| text.extend_from_slice(written_unescaped.as_bytes()));
                self.half_escaped.push(Form {
                    name: Some(secret),
                    range,
                });
            }
        }
    }

    fn add_in_json(&mut self, secret: usize, form: Range<usize>, body: Range<usize>) {
        self.escaped_in_json.push(Form {
            name: None,
            range: body,
        });
        self.escaped_in_json.push(Form {
            name: Some(secret),
            range: form,
        });
    }
}

fn in_json(text: &[u8], decoded: &[Form], escaped_in_json: Vec<Form>) -> Vec<Form> {
    if escaped_in_json.is_empty() {
        return Vec::new();
    }
    let same_in_json = decoded.iter().filter(|form| {
        !text[form.range.clone()]
            .iter()
            .copied()
            .any(is_json_escaped)
    });
    let unnamed = same_in_json.map(|form| Form {
        name: None,
        range: form.range.clone(),
    });
    unnamed.chain(escaped_in_json).collect()
}

fn is_replaced_in_url_safe(byte: u8) -> bool {
    matches!(byte, b'+' | b'/')
}

fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || UNRESERVED_PUNCTUATION.contains(&byte)
}

fn is_uri_component(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || URI_COMPONENT_PUNCTUATION.contains(&byte)
}

fn is_printed_by_ascii_json(character: char) -> bool {
    character.is_ascii() && character != DELETE
}

fn ascii_json(body: &str) -> String {
    let mut ascii = Vec::with_capacity(body.len());
    for character in body.chars() {
        if is_printed_by_ascii_json(character) {
            ascii.extend_from_slice(character.encode_utf8(&mut [0; 4]).as_bytes());
            continue;
        }
        for unit in character.encode_utf16(&mut [0; 2]) {
            ascii.extend_from_slice(UNICODE_ESCAPE_PREFIX);
            push_hex(&mut ascii, &unit.to_be_bytes(), HexCase::Lower);
        }
    }
    String::from_utf8(ascii).expect("a JSON string body escaped to ASCII is UTF-8")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    const MAX_DECODED_PATTERNS: usize = 17;
    const MAX_IN_JSON_PATTERNS: usize = 19;
    const MAX_TEXT_BYTES_PER_SECRET_BYTE: usize = 45;
    const MAX_TEXT_ROUNDING_BYTES: usize = 24;
    const SECRET_BYTES: [usize; 3] = [8, 64, 8192];
    const EVERY_FORM_START: &str = "\u{7f}\u{7f}\u{7f}!";
    const CONTROL: &str = "\u{1}";
    const MIXED: &str = "\u{1}\u{7f}é!?>\"\\";
    const NON_ASCII: &str = "é";
    const FILLER: char = '!';
    const PLAIN_ASCII: &str = "canary-plain-7f3a9c";
    const BASE64_LIKE: &str = "QUJDREVGR0g+/w==";

    fn derived(value: &str) -> SecretForms {
        derive(vec![("name".to_owned(), value.to_owned())])
    }

    fn distinct<'t>(text: &'t [u8], forms: &[Form]) -> BTreeSet<&'t [u8]> {
        forms.iter().map(|form| &text[form.range.clone()]).collect()
    }

    fn cycled(start: &str, unit: &str, bytes: usize) -> String {
        let mut value = start.to_owned();
        for character in unit.chars().cycle() {
            if value.len() + character.len_utf8() > bytes {
                break;
            }
            value.push(character);
        }
        while value.len() < bytes {
            value.push(FILLER);
        }
        value
    }

    #[test]
    fn worst_case_value_stays_within_the_pattern_and_text_bounds() {
        for bytes in SECRET_BYTES {
            let every_form = derived(&cycled(EVERY_FORM_START, CONTROL, bytes));
            let text = &every_form.named_text.text;
            assert_eq!(
                distinct(text, &every_form.decoded).len(),
                MAX_DECODED_PATTERNS,
                "{bytes} bytes"
            );
            assert_eq!(
                distinct(text, &every_form.in_json).len(),
                MAX_IN_JSON_PATTERNS,
                "{bytes} bytes"
            );

            for (start, unit) in [
                (EVERY_FORM_START, CONTROL),
                ("", CONTROL),
                ("", MIXED),
                ("", NON_ASCII),
            ] {
                let forms = derived(&cycled(start, unit, bytes));
                let text = &forms.named_text.text;
                let case = format!("{bytes} bytes of {unit:?} after {start:?}");
                assert!(
                    distinct(text, &forms.decoded).len() <= MAX_DECODED_PATTERNS,
                    "{case}"
                );
                assert!(
                    distinct(text, &forms.in_json).len() <= MAX_IN_JSON_PATTERNS,
                    "{case}"
                );
                assert!(
                    text.len() <= MAX_TEXT_BYTES_PER_SECRET_BYTE * bytes + MAX_TEXT_ROUNDING_BYTES,
                    "{case}: {} text bytes",
                    text.len()
                );
            }
        }
    }

    #[test]
    fn plain_ascii_value_has_no_json_list_and_no_repeated_form() {
        let forms = derived(PLAIN_ASCII);

        assert!(forms.in_json.is_empty());
        assert_eq!(
            distinct(&forms.named_text.text, &forms.decoded).len(),
            forms.decoded.len()
        );
    }

    #[test]
    fn value_without_an_escaped_byte_has_no_half_escaped_form() {
        for value in [PLAIN_ASCII, BASE64_LIKE, NON_ASCII] {
            assert!(derived(value).half_escaped.is_empty(), "{value}");
        }
    }
}
