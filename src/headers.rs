//! Record headers, the same type on produce and consume.

use std::fmt;
use std::ops::Deref;

use bytes::Bytes;

/// A header key: UTF-8 text held as [`Bytes`].
///
/// A consumed key is a view into the fetched buffer, checked as UTF-8 once
/// at decode. A `&'static str` or a `String` becomes a key without a copy.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HeaderKey(Bytes);

impl HeaderKey {
    /// The key as text.
    #[inline]
    pub fn as_str(&self) -> &str {
        // Every constructor checks UTF-8; the fallback is unreachable.
        std::str::from_utf8(&self.0).unwrap_or_default()
    }

    /// A key from wire bytes: kept as is when UTF-8, else converted lossily
    /// (U+FFFD), as Java's `Header.key()` does.
    pub(crate) fn from_wire(bytes: Bytes) -> Self {
        match std::str::from_utf8(&bytes) {
            Ok(_) => Self(bytes),
            Err(_) => Self(Bytes::from(String::from_utf8_lossy(&bytes).into_owned())),
        }
    }

    /// The key's bytes, for encoding.
    #[inline]
    pub(crate) fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

impl Deref for HeaderKey {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for HeaderKey {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl From<&'static str> for HeaderKey {
    #[inline]
    fn from(key: &'static str) -> Self {
        Self(Bytes::from_static(key.as_bytes()))
    }
}

impl From<String> for HeaderKey {
    #[inline]
    fn from(key: String) -> Self {
        Self(Bytes::from(key))
    }
}

impl PartialEq<str> for HeaderKey {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.0 == other.as_bytes()
    }
}

impl PartialEq<&str> for HeaderKey {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.0 == other.as_bytes()
    }
}

impl fmt::Debug for HeaderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl fmt::Display for HeaderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Record headers, the same type on produce and consume: keys in order,
/// duplicates kept, and `None` for a null value (distinct from an empty one).
///
/// Lookups by key follow Java's `Headers.lastHeader`: [`get`](Self::get) and
/// [`get_str`](Self::get_str) return the last header with that key.
///
/// ```
/// use bytes::Bytes;
/// use krafka::Headers;
///
/// let mut headers = Headers::new();
/// headers.append("trace-id", Some(Bytes::from_static(b"a")));
/// headers.append("trace-id", Some(Bytes::from_static(b"b")));
/// headers.append("flag", None);
///
/// assert_eq!(headers.len(), 3);
/// assert_eq!(headers.get_str("trace-id"), Some("b"));
/// assert_eq!(headers.get("flag"), Some(None));
/// assert_eq!(headers.get("missing"), None);
/// assert_eq!(headers.get_all("trace-id").count(), 2);
/// for (key, value) in &headers {
///     println!("{key}: {value:?}");
/// }
/// ```
///
/// The type is not a `Vec` of `(String, Option<Bytes>)` pairs:
///
/// ```compile_fail
/// let mut headers = krafka::Headers::new();
/// headers.push(("trace-id".to_string(), None));
/// ```
///
/// ```compile_fail
/// let headers = krafka::Headers::new();
/// for (key, _value) in &headers {
///     let _owned: &String = key;
/// }
/// ```
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Headers(Vec<(HeaderKey, Option<Bytes>)>);

impl Headers {
    /// No headers.
    #[inline]
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    /// No headers, with room for `capacity`.
    #[inline]
    pub fn with_capacity(capacity: usize) -> Self {
        Self(Vec::with_capacity(capacity))
    }

    /// The number of headers, duplicates included.
    #[inline]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no headers.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every header in order: the key, and the value or `None` when null.
    #[inline]
    pub fn iter(&self) -> Iter<'_> {
        Iter(self.0.iter())
    }

    /// The last header named `key`: `Some(Some(value))`, `Some(None)` for a
    /// null value, `None` when there is no such header.
    pub fn get(&self, key: &str) -> Option<Option<&Bytes>> {
        self.0
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.as_ref())
    }

    /// Every value of the headers named `key`, nulls included, in order.
    pub fn get_all<'a>(&'a self, key: &'a str) -> impl Iterator<Item = Option<&'a Bytes>> + 'a {
        self.0
            .iter()
            .filter(move |(k, _)| *k == key)
            .map(|(_, v)| v.as_ref())
    }

    /// The last header named `key` as text; `None` when it is missing, null
    /// or not UTF-8.
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.get(key)
            .flatten()
            .and_then(|v| std::str::from_utf8(v).ok())
    }

    /// Append a header. An existing header with the same key is kept, as
    /// Kafka allows repeated keys.
    #[inline]
    pub fn append(&mut self, key: impl Into<HeaderKey>, value: Option<Bytes>) {
        self.0.push((key.into(), value));
    }

    /// Remove every header named `key`; whether any was removed.
    pub fn remove(&mut self, key: &str) -> bool {
        let before = self.0.len();
        self.0.retain(|(k, _)| *k != key);
        self.0.len() != before
    }

    /// The headers as stored, for encoding.
    #[inline]
    pub(crate) fn entries(&self) -> &[(HeaderKey, Option<Bytes>)] {
        &self.0
    }

    /// Headers decoded from the wire. Reuses the decoded vector's block, so
    /// a record's headers cost one allocation; a key that is not UTF-8 is
    /// converted lossily.
    pub(crate) fn from_wire(headers: Vec<crate::protocol::RecordHeader>) -> Self {
        Self(
            headers
                .into_iter()
                .map(|h| (HeaderKey::from_wire(h.key), h.value))
                .collect(),
        )
    }
}

impl fmt::Debug for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// Iterator over [`Headers`], from [`Headers::iter`].
#[derive(Clone, Debug)]
pub struct Iter<'a>(std::slice::Iter<'a, (HeaderKey, Option<Bytes>)>);

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a str, Option<&'a Bytes>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|(k, v)| (k.as_str(), v.as_ref()))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl DoubleEndedIterator for Iter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        self.0.next_back().map(|(k, v)| (k.as_str(), v.as_ref()))
    }
}

impl ExactSizeIterator for Iter<'_> {}

impl<'a> IntoIterator for &'a Headers {
    type Item = (&'a str, Option<&'a Bytes>);
    type IntoIter = Iter<'a>;

    #[inline]
    fn into_iter(self) -> Iter<'a> {
        self.iter()
    }
}

impl<K: Into<HeaderKey>> FromIterator<(K, Option<Bytes>)> for Headers {
    fn from_iter<I: IntoIterator<Item = (K, Option<Bytes>)>>(iter: I) -> Self {
        Self(iter.into_iter().map(|(k, v)| (k.into(), v)).collect())
    }
}

impl<K: Into<HeaderKey>> Extend<(K, Option<Bytes>)> for Headers {
    fn extend<I: IntoIterator<Item = (K, Option<Bytes>)>>(&mut self, iter: I) {
        self.0.extend(iter.into_iter().map(|(k, v)| (k.into(), v)));
    }
}

impl From<Vec<(String, Option<Bytes>)>> for Headers {
    fn from(headers: Vec<(String, Option<Bytes>)>) -> Self {
        headers.into_iter().collect()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::protocol::RecordHeader;

    fn b(s: &'static str) -> Option<Bytes> {
        Some(Bytes::from_static(s.as_bytes()))
    }

    #[test]
    fn new_with_capacity_len_is_empty() {
        let headers = Headers::new();
        assert!(headers.is_empty());
        assert_eq!(headers.len(), 0);
        let mut headers = Headers::with_capacity(4);
        assert!(headers.is_empty());
        headers.append("k", None);
        assert_eq!(headers.len(), 1);
        assert!(!headers.is_empty());
    }

    #[test]
    fn remove_drops_every_header_with_the_key() {
        let mut headers = Headers::new();
        headers.append("id", None);
        headers.append("other", Some(Bytes::from_static(b"x")));
        headers.append("id", Some(Bytes::from_static(b"v")));
        assert!(headers.remove("id"));
        assert!(!headers.remove("id"));
        assert_eq!(headers.len(), 1);
        assert_eq!(headers.get_str("other"), Some("x"));
    }

    #[test]
    fn append_keeps_repeats_and_get_returns_the_last() {
        let mut headers = Headers::new();
        headers.append("trace-id", b("first"));
        headers.append(String::from("trace-id"), b("second"));
        headers.append("other", b("x"));
        assert_eq!(headers.len(), 3, "append keeps repeated keys");
        assert_eq!(headers.get("trace-id"), Some(b("second").as_ref()));
        assert_eq!(headers.get_str("trace-id"), Some("second"));
        assert_eq!(headers.get("missing"), None);
    }

    #[test]
    fn get_all_keeps_order_and_nulls() {
        let headers: Headers = [("k", b("a")), ("k", None), ("x", b("y")), ("k", b("b"))]
            .into_iter()
            .collect();
        let all: Vec<_> = headers.get_all("k").collect();
        assert_eq!(all, vec![b("a").as_ref(), None, b("b").as_ref()]);
        assert_eq!(headers.get_all("missing").count(), 0);
    }

    #[test]
    fn null_is_not_empty() {
        let mut headers = Headers::new();
        headers.append("null", None);
        headers.append("empty", Some(Bytes::new()));
        assert_eq!(headers.get("null"), Some(None));
        assert_eq!(headers.get("empty"), Some(Some(&Bytes::new())));
        assert_eq!(headers.get_str("null"), None);
        assert_eq!(headers.get_str("empty"), Some(""));
    }

    #[test]
    fn get_str_is_none_for_non_utf8_values() {
        let mut headers = Headers::new();
        headers.append("bin", Some(Bytes::from_static(b"\xff")));
        assert_eq!(headers.get_str("bin"), None);
        assert!(headers.get("bin").is_some());
    }

    #[test]
    fn iter_yields_str_keys_in_order() {
        let headers = Headers::from(vec![
            ("a".to_string(), b("1")),
            ("b".to_string(), None),
            ("a".to_string(), b("2")),
        ]);
        let pairs: Vec<_> = headers.iter().collect();
        assert_eq!(
            pairs,
            vec![("a", b("1").as_ref()), ("b", None), ("a", b("2").as_ref())]
        );
        let keys: Vec<&str> = (&headers).into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, ["a", "b", "a"]);
        assert_eq!(headers.iter().next_back().map(|(k, _)| k), Some("a"));
        assert_eq!(headers.iter().len(), 3);
    }

    #[test]
    fn extend_appends() {
        let mut headers = Headers::new();
        headers.extend([("a", b("1"))]);
        headers.extend(vec![(String::from("a"), None)]);
        assert_eq!(headers.get_all("a").count(), 2);
    }

    #[test]
    fn header_key_conversions() {
        let key = HeaderKey::from("static");
        assert_eq!(key.as_str(), "static");
        assert_eq!(&*key, "static");
        assert_eq!(key, "static");
        assert_eq!(AsRef::<str>::as_ref(&key), "static");
        assert_eq!(key.to_string(), "static");
        assert_eq!(format!("{key:?}"), "\"static\"");
        let owned = String::from("owned");
        let ptr = owned.as_ptr();
        let key = HeaderKey::from(owned);
        assert_eq!(key.as_bytes().as_ptr(), ptr, "a String key is not copied");
    }

    /// Wire headers keep their order, duplicates and nulls; a non-UTF-8 key
    /// is converted lossily and the record is still delivered.
    #[test]
    fn wire_headers_round_trip_order_duplicates_and_nulls() {
        let wire = vec![
            RecordHeader::new(Bytes::from_static(b"k"), Bytes::from_static(b"1")),
            RecordHeader::null(Bytes::from_static(b"k")),
            RecordHeader::new(Bytes::from_static(b"e"), Bytes::new()),
            RecordHeader::new(Bytes::from_static(b"tr\xffce"), Bytes::from_static(b"v")),
        ];
        let headers = Headers::from_wire(wire);
        let pairs: Vec<_> = headers.iter().collect();
        assert_eq!(
            pairs,
            vec![
                ("k", b("1").as_ref()),
                ("k", None),
                ("e", Some(&Bytes::new())),
                ("tr\u{fffd}ce", b("v").as_ref()),
            ]
        );
    }

    #[test]
    fn debug_lists_pairs() {
        let headers: Headers = [("k", b("v"))].into_iter().collect();
        assert_eq!(format!("{headers:?}"), "[(\"k\", Some(b\"v\"))]");
    }
}
