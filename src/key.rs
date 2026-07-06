use std::hash::Hash;

use crate::Error;

/// A map key.
///
/// Keys live in memory as `K`, but are encoded to a `String` at every
/// persistence / wire boundary (redb key bytes, Redis hash field, pub/sub
/// payload). For `String` the encoding is the identity, so on-disk files and
/// the Redis wire format stay byte-compatible with string-keyed maps (including
/// the Go implementation).
///
/// Binary keys (addresses, hashes) are supported out of the box via the
/// `Vec<u8>` and `[u8; N]` implementations, which hex-encode. Custom key types
/// implement this trait directly.
pub trait Key: Clone + Eq + Hash + Send + Sync + 'static {
    /// Encode to the string form used for storage and the wire.
    fn to_key(&self) -> String;
    /// Decode from the string form. Called when loading state or applying a
    /// synced update.
    fn from_key(s: &str) -> Result<Self, Error>;
}

impl Key for String {
    fn to_key(&self) -> String {
        self.clone()
    }
    fn from_key(s: &str) -> Result<Self, Error> {
        Ok(s.to_owned())
    }
}

macro_rules! impl_key_for_int {
    ($($t:ty),*) => {$(
        impl Key for $t {
            fn to_key(&self) -> String {
                self.to_string()
            }
            fn from_key(s: &str) -> Result<Self, Error> {
                s.parse().map_err(|_| Error::Key(format!("invalid {}: {s:?}", stringify!($t))))
            }
        }
    )*};
}

impl_key_for_int!(u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize);

impl Key for Vec<u8> {
    fn to_key(&self) -> String {
        to_hex(self)
    }
    fn from_key(s: &str) -> Result<Self, Error> {
        from_hex(s)
    }
}

impl<const N: usize> Key for [u8; N] {
    fn to_key(&self) -> String {
        to_hex(self)
    }
    fn from_key(s: &str) -> Result<Self, Error> {
        from_hex(s)?
            .try_into()
            .map_err(|_| Error::Key(format!("invalid [u8; {N}]: {s:?}")))
    }
}

/// Lowercase hex encoding, no `0x` prefix.
pub fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from_digit((b >> 4) as u32, 16).unwrap());
        s.push(char::from_digit((b & 0xf) as u32, 16).unwrap());
    }
    s
}

/// Decode lowercase/uppercase hex, tolerating a leading `0x`.
pub fn from_hex(s: &str) -> Result<Vec<u8>, Error> {
    let s = s.strip_prefix("0x").unwrap_or(s);
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(Error::Key(format!("odd-length hex: {s:?}")));
    }
    bytes
        .chunks(2)
        .map(|c| Ok(nibble(c[0], s)? << 4 | nibble(c[1], s)?))
        .collect()
}

fn nibble(b: u8, s: &str) -> Result<u8, Error> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(Error::Key(format!("invalid hex: {s:?}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_roundtrip() {
        let addr = [0xde, 0xad, 0xbe, 0xef];
        assert_eq!(to_hex(&addr), "deadbeef");
        assert_eq!(from_hex("deadbeef").unwrap(), addr);
        assert_eq!(from_hex("0xDEADBEEF").unwrap(), addr);
    }

    #[test]
    fn from_hex_rejects_bad_input() {
        assert!(from_hex("abc").is_err());
        assert!(from_hex("zz").is_err());
        assert!(from_hex("+a").is_err());
        assert!(from_hex("日本").is_err());
    }

    #[test]
    fn array_key_roundtrip() {
        let addr: [u8; 20] = [0x11; 20];
        let s = addr.to_key();
        assert_eq!(<[u8; 20]>::from_key(&s).unwrap(), addr);
        assert!(<[u8; 20]>::from_key("aabb").is_err());
    }
}
