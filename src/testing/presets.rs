//! The API version ranges real Kafka releases advertise, for
//! [`FakeBroker::emulate`](super::FakeBroker::emulate).
//!
//! Each table is the ApiVersions v0 answer of the `apache/kafka` image named
//! above it, on its default single-node KRaft configuration, written by
//! `python3 xtask/record_api_versions.py <version>`. Rows are
//! `(api_key, min_version, max_version)`.

/// A Kafka release whose advertised API versions the fake broker can emulate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum KafkaVersion {
    /// Apache Kafka 3.9.0: the last 3.x release. The KIP-848 consumer
    /// protocol is not generally available and transactions run TV1.
    V3_9,
    /// Apache Kafka 4.0.0: the KIP-848 consumer protocol is generally
    /// available and `Produce` v12 and `EndTxn` v5 make TV2 reachable.
    V4_0,
}

impl KafkaVersion {
    /// The recorded `(api_key, min_version, max_version)` rows, by key.
    pub(crate) fn api_versions(self) -> &'static [(i16, i16, i16)] {
        match self {
            Self::V3_9 => KAFKA_3_9_0,
            Self::V4_0 => KAFKA_4_0_0,
        }
    }

    /// The recorded range of `api_key`, if the release advertises it.
    pub(crate) fn range(self, api_key: i16) -> Option<(i16, i16)> {
        self.api_versions()
            .iter()
            .find(|(key, _, _)| *key == api_key)
            .map(|&(_, min, max)| (min, max))
    }
}

#[rustfmt::skip]
const KAFKA_3_9_0: &[(i16, i16, i16)] = &[
// recorded 3.9.0 begin
// apache/kafka@sha256:fbc7d7c428e3755cf36518d4976596002477e4c052d1f80b5b9eafd06d0fff2f, ApiVersions v0, 2026-12-16
    (0, 0, 11),
    (1, 0, 17),
    (2, 0, 9),
    (3, 0, 12),
    (8, 0, 9),
    (9, 0, 9),
    (10, 0, 6),
    (11, 0, 9),
    (12, 0, 4),
    (13, 0, 5),
    (14, 0, 5),
    (15, 0, 5),
    (16, 0, 5),
    (17, 0, 1),
    (18, 0, 4),
    (19, 0, 7),
    (20, 0, 6),
    (21, 0, 2),
    (22, 0, 5),
    (23, 0, 4),
    (24, 0, 5),
    (25, 0, 4),
    (26, 0, 4),
    (27, 0, 1),
    (28, 0, 4),
    (29, 0, 3),
    (30, 0, 3),
    (31, 0, 3),
    (32, 0, 4),
    (33, 0, 2),
    (34, 0, 2),
    (35, 0, 4),
    (36, 0, 2),
    (37, 0, 3),
    (38, 0, 3),
    (39, 0, 2),
    (40, 0, 2),
    (41, 0, 3),
    (42, 0, 2),
    (43, 0, 2),
    (44, 0, 1),
    (45, 0, 0),
    (46, 0, 0),
    (47, 0, 0),
    (48, 0, 1),
    (49, 0, 1),
    (50, 0, 0),
    (51, 0, 0),
    (55, 0, 2),
    (57, 0, 1),
    (60, 0, 1),
    (61, 0, 0),
    (64, 0, 0),
    (65, 0, 0),
    (66, 0, 1),
    (68, 0, 0),
    (69, 0, 0),
    (74, 0, 0),
    (75, 0, 0),
    (80, 0, 0),
    (81, 0, 0),
// recorded 3.9.0 end
];

#[rustfmt::skip]
const KAFKA_4_0_0: &[(i16, i16, i16)] = &[
// recorded 4.0.0 begin
// apache/kafka@sha256:3f7b939115cd4872e9cee9369d80bd69712fde55f9902f46d793f64848dedc75, ApiVersions v0, 2026-12-16
    (0, 0, 12),
    (1, 4, 17),
    (2, 1, 10),
    (3, 0, 13),
    (8, 2, 9),
    (9, 1, 9),
    (10, 0, 6),
    (11, 2, 9),
    (12, 0, 4),
    (13, 0, 5),
    (14, 0, 5),
    (15, 0, 6),
    (16, 0, 5),
    (17, 0, 1),
    (18, 0, 4),
    (19, 2, 7),
    (20, 1, 6),
    (21, 0, 2),
    (22, 0, 5),
    (23, 2, 4),
    (24, 0, 5),
    (25, 0, 4),
    (26, 0, 5),
    (27, 1, 1),
    (28, 0, 5),
    (29, 1, 3),
    (30, 1, 3),
    (31, 1, 3),
    (32, 1, 4),
    (33, 0, 2),
    (34, 1, 2),
    (35, 1, 4),
    (36, 0, 2),
    (37, 0, 3),
    (38, 1, 3),
    (39, 1, 2),
    (40, 1, 2),
    (41, 1, 3),
    (42, 0, 2),
    (43, 0, 2),
    (44, 0, 1),
    (45, 0, 0),
    (46, 0, 0),
    (47, 0, 0),
    (48, 0, 1),
    (49, 0, 1),
    (50, 0, 0),
    (51, 0, 0),
    (55, 0, 2),
    (57, 0, 2),
    (60, 0, 2),
    (61, 0, 0),
    (64, 0, 0),
    (65, 0, 0),
    (66, 0, 1),
    (68, 0, 1),
    (69, 0, 1),
    (74, 0, 0),
    (75, 0, 0),
    (80, 0, 0),
    (81, 0, 0),
// recorded 4.0.0 end
];
