use std::ops::Range;

const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const BASE64_PAD: u8 = b'=';
const BASE64_GROUP_BYTES: usize = 3;
const BASE64_GROUP_CHARS: usize = 4;
const SEXTET_SHIFTS: [u32; BASE64_GROUP_CHARS] = [18, 12, 6, 0];
const SEXTET_MASK: u32 = 0x3F;
const LOWER_HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
const UPPER_HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";
const HEX_DIGITS_PER_BYTE: usize = 2;
const HEX_DIGIT_BITS: u32 = 4;
const LOW_HEX_DIGIT_MASK: u8 = 0x0F;
const PERCENT: u8 = b'%';

#[derive(Clone, Copy)]
pub(crate) enum HexCase {
    Lower,
    Upper,
}

pub(crate) fn push_base64(encoded: &mut Vec<u8>, bytes: &[u8]) {
    let start = encoded.len();
    let groups = bytes.len().div_ceil(BASE64_GROUP_BYTES);
    encoded.resize(start + groups * BASE64_GROUP_CHARS, BASE64_PAD);
    let (whole_groups, rest) = bytes.as_chunks::<BASE64_GROUP_BYTES>();
    let (whole_chars, rest_chars) =
        encoded[start..].split_at_mut(whole_groups.len() * BASE64_GROUP_CHARS);
    let whole_chars = whole_chars.as_chunks_mut::<BASE64_GROUP_CHARS>().0;
    for (chars, &group) in whole_chars.iter_mut().zip(whole_groups) {
        *chars = sextets(group);
    }
    if rest.is_empty() {
        return;
    }
    let mut zero_filled = [0; BASE64_GROUP_BYTES];
    zero_filled[..rest.len()].copy_from_slice(rest);
    let data_chars = rest.len() + 1;
    rest_chars[..data_chars].copy_from_slice(&sextets(zero_filled)[..data_chars]);
}

fn sextets([first, second, third]: [u8; BASE64_GROUP_BYTES]) -> [u8; BASE64_GROUP_CHARS] {
    let group = u32::from_be_bytes([0, first, second, third]);
    SEXTET_SHIFTS.map(|shift| BASE64_ALPHABET[(group >> shift & SEXTET_MASK) as usize])
}

pub(crate) fn push_url_safe(encoded: &mut Vec<u8>, standard: Range<usize>) {
    let start = encoded.len();
    encoded.extend_from_within(standard);
    for byte in &mut encoded[start..] {
        *byte = match *byte {
            b'+' => b'-',
            b'/' => b'_',
            shared => shared,
        };
    }
}

pub(crate) fn push_hex(encoded: &mut Vec<u8>, bytes: &[u8], case: HexCase) {
    let digits = match case {
        HexCase::Lower => LOWER_HEX_DIGITS,
        HexCase::Upper => UPPER_HEX_DIGITS,
    };
    let start = encoded.len();
    encoded.resize(start + HEX_DIGITS_PER_BYTE * bytes.len(), 0);
    let pairs = encoded[start..].as_chunks_mut::<HEX_DIGITS_PER_BYTE>().0;
    for (pair, byte) in pairs.iter_mut().zip(bytes) {
        *pair = [
            digits[usize::from(byte >> HEX_DIGIT_BITS)],
            digits[usize::from(byte & LOW_HEX_DIGIT_MASK)],
        ];
    }
}

pub(crate) fn push_percent(encoded: &mut Vec<u8>, bytes: &[u8], kept: fn(u8) -> bool) {
    for &byte in bytes {
        if kept(byte) {
            encoded.push(byte);
        } else {
            encoded.push(PERCENT);
            push_hex(encoded, &[byte], HexCase::Upper);
        }
    }
}
