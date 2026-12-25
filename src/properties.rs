//! Configuration by Kafka property name.
//!
//! [`Properties`] holds `key=value` settings read from a Java `.properties`
//! file, from `KAFKA_*` environment variables or built in code. Every builder
//! applies them through one table that maps each Java property name, and its
//! librdkafka spelling, onto the builder's ordinary setter: a property and a
//! setter call are the same setting.

use std::path::Path;
use std::time::Duration;

use zeroize::Zeroizing;

use crate::admin::AdminClient;
use crate::auth::{AuthConfig, TlsConfig};
use crate::client::KafkaBuilder;
use crate::consumer::{
    AutoOffsetReset, ConsumerBuilder, GroupProtocol, IsolationLevel, PartitionAssignmentStrategy,
};
use crate::error::{KrafkaError, Result};
use crate::metadata::MetadataRecoveryStrategy;
use crate::producer::{Acks, ProducerBuilder};
use crate::protocol::Compression;
use crate::share_consumer::{AcknowledgementMode, AcquireMode, ShareConsumerBuilder};

/// Settings by Kafka property name, such as `linger.ms` or
/// `security.protocol`.
///
/// Read a Java `client.properties` file with [`from_file`](Self::from_file),
/// the `KAFKA_*` environment with [`from_env`](Self::from_env), or collect
/// pairs in code. Hand the result to
/// [`Kafka::builder_from_properties`](crate::Kafka::builder_from_properties) and to
/// each role builder's `properties`: every builder applies the keys it owns
/// and skips the keys of the others, so one file configures every client.
///
/// ```rust,no_run
/// use krafka::{Kafka, Properties};
///
/// # async fn example() -> krafka::Result<()> {
/// let props = Properties::from_file("client.properties")?;
/// let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
/// let producer = kafka.producer().properties(&props)?.build().await?;
/// # Ok(())
/// # }
/// ```
///
/// A later value for the same key replaces the earlier one. Values are
/// zeroized when dropped, and `Debug` prints the keys only, so a password
/// never reaches a log through this type.
#[derive(Clone, Default)]
pub struct Properties {
    entries: Vec<(String, Zeroizing<String>)>,
}

impl std::fmt::Debug for Properties {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Properties")
            .field(
                "keys",
                &self.entries.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for Properties {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        let mut props = Self::new();
        for (key, value) in iter {
            props.insert(key, value);
        }
        props
    }
}

impl Properties {
    /// No settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse Java `.properties` text: `key=value`, `key: value` or
    /// `key value` per line, `#` and `!` comments, backslash escapes
    /// (including `\uXXXX`) and lines continued with a trailing backslash.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] naming the line of a malformed escape. The
    /// error never contains the line's text.
    pub fn parse(text: &str) -> Result<Self> {
        let mut props = Self::new();
        let mut lines = text.lines().enumerate();
        while let Some((index, first)) = lines.next() {
            let line_no = index + 1;
            let first = first.trim_start_matches([' ', '\t', '\x0c']);
            if first.is_empty() || first.starts_with('#') || first.starts_with('!') {
                continue;
            }
            let mut logical = Zeroizing::new(first.to_string());
            while ends_with_odd_backslashes(&logical) {
                logical.pop();
                match lines.next() {
                    Some((_, next)) => {
                        logical.push_str(next.trim_start_matches([' ', '\t', '\x0c']));
                    }
                    None => break,
                }
            }
            let (key, value) = split_key_value(&logical);
            let key = unescape(key, line_no)?;
            let value = Zeroizing::new(unescape(value, line_no)?);
            props.insert_zeroizing(key, value);
        }
        Ok(props)
    }

    /// Read and [`parse`](Self::parse) a `.properties` file.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] when the file cannot be read or is malformed.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = Zeroizing::new(std::fs::read_to_string(path).map_err(|e| {
            KrafkaError::config(format!(
                "cannot read properties file {}: {e}",
                path.display()
            ))
        })?);
        Self::parse(&text)
    }

    /// The `KAFKA_*` environment variables that name a supported property:
    /// the rest of the name, lowercased with `_` read as `.`, is the key, so
    /// `KAFKA_LINGER_MS` is `linger.ms` and `KAFKA_SASL_USERNAME` is
    /// `sasl.username`.
    ///
    /// Other `KAFKA_*` variables (`KAFKA_HOME`, `KAFKA_OPTS`, …) are ignored,
    /// as are empty values and values that are not UTF-8.
    pub fn from_env() -> Self {
        Self::from_vars(std::env::vars_os().filter_map(|(name, value)| {
            Some((name.into_string().ok()?, value.into_string().ok()?))
        }))
    }

    /// [`from_env`](Self::from_env) over the given variables.
    pub(crate) fn from_vars(vars: impl IntoIterator<Item = (String, String)>) -> Self {
        let mut props = Self::new();
        for (name, value) in vars {
            let value = Zeroizing::new(value);
            let Some(rest) = name.strip_prefix("KAFKA_") else {
                continue;
            };
            if value.trim().is_empty() {
                continue;
            }
            let key = rest.to_ascii_lowercase().replace('_', ".");
            if lookup(&key).is_some_and(|row| row.is_settable()) {
                props.insert_zeroizing(key, value);
            }
        }
        props
    }

    /// Set `key` to `value`, replacing an earlier value.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.insert_zeroizing(key.into(), Zeroizing::new(value.into()));
    }

    fn insert_zeroizing(&mut self, key: String, value: Zeroizing<String>) {
        match self.entries.iter_mut().find(|(k, _)| *k == key) {
            Some(entry) => entry.1 = value,
            None => self.entries.push((key, value)),
        }
    }

    /// The value of `key`, if set.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

fn ends_with_odd_backslashes(line: &str) -> bool {
    line.bytes().rev().take_while(|&b| b == b'\\').count() % 2 == 1
}

/// Split a logical line at the first unescaped `=`, `:` or whitespace.
fn split_key_value(line: &str) -> (&str, &str) {
    let mut escaped = false;
    let mut key_end = line.len();
    for (i, c) in line.char_indices() {
        if escaped {
            escaped = false;
        } else if c == '\\' {
            escaped = true;
        } else if matches!(c, '=' | ':' | ' ' | '\t' | '\x0c') {
            key_end = i;
            break;
        }
    }
    let key = &line[..key_end];
    let rest = line[key_end..].trim_start_matches([' ', '\t', '\x0c']);
    let rest = rest
        .strip_prefix(['=', ':'])
        .map_or(rest, |r| r.trim_start_matches([' ', '\t', '\x0c']));
    (key, rest)
}

fn unescape(raw: &str, line_no: usize) -> Result<String> {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\x0c'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let decoded = (hex.len() == 4)
                    .then(|| u32::from_str_radix(&hex, 16).ok())
                    .flatten()
                    .and_then(char::from_u32)
                    .ok_or_else(|| {
                        KrafkaError::config(format!(
                            "properties line {line_no}: malformed \\uXXXX escape"
                        ))
                    })?;
                out.push(decoded);
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

type Setter<B> = fn(B, &str, &str) -> Result<B>;

/// One property: its Java name, the librdkafka spellings it also answers to,
/// and what it sets.
pub(crate) struct Row {
    key: &'static str,
    aliases: &'static [&'static str],
    target: Target,
    /// The krafka setting, for the migration guide.
    #[cfg_attr(not(test), allow(dead_code))]
    doc: &'static str,
}

#[derive(Clone, Copy)]
enum Target {
    /// A connection setting on [`KafkaBuilder`].
    Handle(Setter<KafkaBuilder>),
    /// Kept on the [`KafkaBuilder`] and assembled into one [`AuthConfig`] at
    /// `connect`: the protocol, mechanism, JAAS line and TLS files only mean
    /// something together.
    Security,
    /// A setting of one or more role builders.
    Role(Roles),
    /// Read by the application, not the client: every `properties` skips it
    /// and `set` names where it goes.
    Application(&'static str),
    /// Known, and refused with the reason.
    Unsupported(&'static str),
}

#[derive(Clone, Copy)]
struct Roles {
    producer: Option<Setter<ProducerBuilder>>,
    consumer: Option<Setter<ConsumerBuilder>>,
    share: Option<Setter<ShareConsumerBuilder>>,
    admin: Option<Setter<AdminClient>>,
}

const NO_ROLE: Roles = Roles {
    producer: None,
    consumer: None,
    share: None,
    admin: None,
};

impl Row {
    /// Whether some builder applies this key.
    fn is_settable(&self) -> bool {
        matches!(
            self.target,
            Target::Handle(_) | Target::Security | Target::Role(_)
        )
    }

    /// Where a key goes, for an error from a builder that does not take it.
    fn owners(&self) -> String {
        match self.target {
            Target::Handle(_) | Target::Security => "set it on Kafka::builder".to_string(),
            Target::Role(roles) => {
                let names: Vec<&str> = [
                    roles.producer.map(|_| "ProducerBuilder"),
                    roles.consumer.map(|_| "ConsumerBuilder"),
                    roles.share.map(|_| "ShareConsumerBuilder"),
                    roles.admin.map(|_| "AdminClient"),
                ]
                .into_iter()
                .flatten()
                .collect();
                format!("set it on {}", names.join(" or "))
            }
            Target::Application(note) | Target::Unsupported(note) => note.to_string(),
        }
    }
}

/// A builder that applies properties.
pub(crate) trait Apply: Sized {
    /// The builder's name in errors.
    const NAME: &'static str;
    /// This builder's setter for `row`, if it takes the key.
    fn setter(row: &Row) -> Option<Setter<Self>>;
}

impl Apply for KafkaBuilder {
    const NAME: &'static str = "Kafka::builder";
    fn setter(row: &Row) -> Option<Setter<Self>> {
        match row.target {
            Target::Handle(f) => Some(f),
            Target::Security => Some(|b, key, value| {
                let key = lookup(key).map_or(key, |row| row.key);
                Ok(b.security_property(key, value))
            }),
            _ => None,
        }
    }
}

impl Apply for ProducerBuilder {
    const NAME: &'static str = "ProducerBuilder";
    fn setter(row: &Row) -> Option<Setter<Self>> {
        match row.target {
            Target::Role(roles) => roles.producer,
            _ => None,
        }
    }
}

impl Apply for ConsumerBuilder {
    const NAME: &'static str = "ConsumerBuilder";
    fn setter(row: &Row) -> Option<Setter<Self>> {
        match row.target {
            Target::Role(roles) => roles.consumer,
            _ => None,
        }
    }
}

impl Apply for ShareConsumerBuilder {
    const NAME: &'static str = "ShareConsumerBuilder";
    fn setter(row: &Row) -> Option<Setter<Self>> {
        match row.target {
            Target::Role(roles) => roles.share,
            _ => None,
        }
    }
}

impl Apply for AdminClient {
    const NAME: &'static str = "AdminClient";
    fn setter(row: &Row) -> Option<Setter<Self>> {
        match row.target {
            Target::Role(roles) => roles.admin,
            _ => None,
        }
    }
}

/// Apply one property to `builder`; the body of every builder's `set`.
pub(crate) fn set<B: Apply>(builder: B, key: &str, value: &str) -> Result<B> {
    let row = known(key)?;
    match B::setter(row) {
        Some(setter) => setter(builder, key, value),
        None => Err(KrafkaError::config(format!(
            "{key} is not a {} setting: {}",
            B::NAME,
            row.owners()
        ))),
    }
}

/// Apply every property `builder` takes and skip the other known keys; the
/// body of every builder's `properties`.
pub(crate) fn apply<B: Apply>(mut builder: B, props: &Properties) -> Result<B> {
    for (key, value) in props.iter() {
        if let Some(setter) = B::setter(known(key)?) {
            builder = setter(builder, key, value)?;
        }
    }
    Ok(builder)
}

/// The row of a supported or application key; an error naming the reason or
/// the closest supported key otherwise.
fn known(key: &str) -> Result<&'static Row> {
    let row = lookup(key).ok_or_else(|| unknown(key))?;
    match row.target {
        Target::Unsupported(reason) => Err(KrafkaError::config(format!(
            "{key} is not supported: {reason}"
        ))),
        _ => Ok(row),
    }
}

fn lookup(key: &str) -> Option<&'static Row> {
    ROWS.iter()
        .find(|row| row.key == key || row.aliases.contains(&key))
        .or_else(|| {
            SERDE_PREFIXES
                .iter()
                .any(|prefix| key.starts_with(prefix))
                .then_some(&SERDE_ROW)
        })
}

fn unknown(key: &str) -> KrafkaError {
    let closest = ROWS
        .iter()
        .flat_map(|row| std::iter::once(row.key).chain(row.aliases.iter().copied()))
        .map(|candidate| (levenshtein(key, candidate), candidate))
        .min();
    match closest {
        Some((distance, candidate)) if distance <= 3 => {
            KrafkaError::config(format!("unknown property {key}; did you mean {candidate}?"))
        }
        _ => KrafkaError::config(format!(
            "unknown property {key}; the configuration guide lists every supported key"
        )),
    }
}

fn levenshtein(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut previous = row[0];
        row[0] = i + 1;
        for (j, &cb) in b.iter().enumerate() {
            let substitution = previous + usize::from(ca != cb);
            previous = row[j + 1];
            row[j + 1] = substitution.min(row[j] + 1).min(previous + 1);
        }
    }
    row[b.len()]
}

const SERDE_PREFIXES: &[&str] = &["schema.registry.", "basic.auth.", "bearer.auth."];

static SERDE_ROW: Row = Row {
    key: "schema.registry.*",
    aliases: &[],
    target: Target::Application(
        "read by the application's serializers; krafka skips it (see krafka::serdes)",
    ),
    doc: "skipped: read by your serializers",
};

// ---------------------------------------------------------------------------
// Value parsers. No error formats a value: a value can be a secret, under
// its own key or a misspelled one.
// ---------------------------------------------------------------------------

fn invalid(key: &str, expected: &str) -> KrafkaError {
    KrafkaError::config(format!("{key}: expected {expected}"))
}

fn millis(key: &str, value: &str) -> Result<Duration> {
    value
        .trim()
        .parse::<u64>()
        .map(Duration::from_millis)
        .map_err(|_| invalid(key, "a duration in milliseconds"))
}

fn boolean(key: &str, value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid(key, "true or false")),
    }
}

fn size(key: &str, value: &str) -> Result<usize> {
    value
        .trim()
        .parse::<usize>()
        .map_err(|_| invalid(key, "a non-negative integer"))
}

/// A socket buffer size; `-1` (Java) and `0` (librdkafka) mean the OS default.
fn buffer(key: &str, value: &str) -> Result<Option<usize>> {
    match value.trim() {
        "-1" | "0" => Ok(None),
        _ => size(key, value).map(Some),
    }
}

fn text(key: &str, value: &str) -> Result<String> {
    let value = value.trim();
    if value.is_empty() {
        return Err(invalid(key, "a non-empty value"));
    }
    Ok(value.to_string())
}

/// Accept only the value that is krafka's fixed behaviour.
fn fixed(key: &str, value: &str, accepted: &[&str], reason: &str) -> Result<()> {
    if accepted
        .iter()
        .any(|a| a.eq_ignore_ascii_case(value.trim()))
    {
        Ok(())
    } else {
        Err(KrafkaError::config(format!("{key}: {reason}")))
    }
}

fn acks(key: &str, value: &str) -> Result<Acks> {
    match value.trim().to_ascii_lowercase().as_str() {
        "all" | "-1" => Ok(Acks::All),
        "1" => Ok(Acks::Leader),
        "0" => Ok(Acks::None),
        _ => Err(invalid(key, "all, -1, 1 or 0")),
    }
}

fn compression(key: &str, value: &str) -> Result<Compression> {
    match value.trim().to_ascii_lowercase().as_str() {
        "none" => Ok(Compression::None),
        "gzip" => Ok(Compression::Gzip),
        "snappy" => Ok(Compression::Snappy),
        "lz4" => Ok(Compression::Lz4),
        "zstd" => Ok(Compression::Zstd),
        _ => Err(invalid(key, "none, gzip, snappy, lz4 or zstd")),
    }
}

fn level(key: &str, value: &str) -> Result<Option<i32>> {
    value
        .trim()
        .parse::<i32>()
        .map(Some)
        .map_err(|_| invalid(key, "an integer compression level"))
}

fn offset_reset(key: &str, value: &str) -> Result<AutoOffsetReset> {
    let value = value.trim().to_ascii_lowercase();
    if let Some(duration) = value.strip_prefix("by_duration:") {
        return iso_duration(duration)
            .map(AutoOffsetReset::ByDuration)
            .ok_or_else(|| {
                invalid(
                    key,
                    "by_duration:<ISO-8601 duration>, such as by_duration:P1DT2H",
                )
            });
    }
    match value.as_str() {
        "earliest" | "smallest" | "beginning" => Ok(AutoOffsetReset::Earliest),
        "latest" | "largest" | "end" => Ok(AutoOffsetReset::Latest),
        "none" | "error" => Ok(AutoOffsetReset::None),
        _ => Err(invalid(
            key,
            "earliest, latest, none or by_duration:<ISO-8601 duration>",
        )),
    }
}

/// `PnDTnHnMn.nS`, as Java's `Duration.parse`, without a sign.
fn iso_duration(text: &str) -> Option<Duration> {
    let text = text.strip_prefix('p')?;
    let (days, time) = match text.split_once('t') {
        Some((days, time)) if !time.is_empty() => (days, Some(time)),
        Some(_) => return None,
        None => (text, None),
    };
    let mut total = Duration::ZERO;
    if !days.is_empty() {
        let n: u64 = days.strip_suffix('d')?.parse().ok()?;
        total += Duration::from_secs(n.checked_mul(86_400)?);
    }
    let mut rest = time.unwrap_or("");
    while !rest.is_empty() {
        let unit_at = rest.find(|c: char| c.is_ascii_alphabetic())?;
        let (number, tail) = rest.split_at(unit_at);
        let unit = tail.chars().next()?;
        rest = &tail[1..];
        let seconds_per = match unit {
            'h' => 3_600.0,
            'm' => 60.0,
            's' => 1.0,
            _ => return None,
        };
        if unit != 's' && number.contains('.') {
            return None;
        }
        let n: f64 = number.parse().ok()?;
        if !n.is_finite() || n < 0.0 {
            return None;
        }
        total += Duration::try_from_secs_f64(n * seconds_per).ok()?;
    }
    if days.is_empty() && time.is_none() {
        return None;
    }
    Some(total)
}

fn isolation(key: &str, value: &str) -> Result<IsolationLevel> {
    match value.trim().to_ascii_lowercase().as_str() {
        "read_committed" => Ok(IsolationLevel::ReadCommitted),
        "read_uncommitted" => Ok(IsolationLevel::ReadUncommitted),
        _ => Err(invalid(key, "read_committed or read_uncommitted")),
    }
}

fn strategies(key: &str, value: &str) -> Result<Vec<PartitionAssignmentStrategy>> {
    let expected =
        "a list of range, roundrobin and cooperative-sticky (or their Java assignor classes)";
    let list = value
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|name| {
            let short = name.rsplit('.').next().unwrap_or(name).to_ascii_lowercase();
            match short.as_str() {
                "range" | "rangeassignor" => Ok(PartitionAssignmentStrategy::Range),
                "roundrobin" | "roundrobinassignor" => Ok(PartitionAssignmentStrategy::RoundRobin),
                "cooperative-sticky" | "cooperativestickyassignor" => {
                    Ok(PartitionAssignmentStrategy::CooperativeSticky)
                }
                _ => Err(invalid(key, expected)),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    if list.is_empty() {
        return Err(invalid(key, expected));
    }
    Ok(list)
}

fn group_protocol(key: &str, value: &str) -> Result<GroupProtocol> {
    match value.trim().to_ascii_lowercase().as_str() {
        "classic" => Ok(GroupProtocol::Classic),
        "consumer" => Ok(GroupProtocol::Consumer),
        "auto" => Ok(GroupProtocol::Auto),
        _ => Err(invalid(key, "classic, consumer or auto")),
    }
}

fn recovery(key: &str, value: &str) -> Result<MetadataRecoveryStrategy> {
    match value.trim().to_ascii_lowercase().as_str() {
        "rebootstrap" => Ok(MetadataRecoveryStrategy::Rebootstrap),
        "none" => Ok(MetadataRecoveryStrategy::None),
        _ => Err(invalid(key, "rebootstrap or none")),
    }
}

fn ack_mode(key: &str, value: &str) -> Result<AcknowledgementMode> {
    match value.trim().to_ascii_lowercase().as_str() {
        "implicit" => Ok(AcknowledgementMode::Implicit),
        "explicit" => Ok(AcknowledgementMode::Explicit),
        _ => Err(invalid(key, "implicit or explicit")),
    }
}

fn acquire_mode(key: &str, value: &str) -> Result<AcquireMode> {
    match value.trim().to_ascii_lowercase().as_str() {
        "batch_optimized" => Ok(AcquireMode::BatchOptimized),
        "record_limit" => Ok(AcquireMode::RecordLimit),
        _ => Err(invalid(key, "batch_optimized or record_limit")),
    }
}

const NO_JAVA_CLASSES: &str =
    "krafka loads no Java classes; register the Rust implementation on the builder in code";
const PRE_SIGNED: &str = "krafka does not sign assertions: write the signed JWT to the file named by \
     sasl.oauthbearer.assertion.file, which is re-read on every token request";
const PEM_ONLY: &str = "krafka reads PEM only: convert the JKS or PKCS#12 store with keytool \
     and openssl, then use ssl.truststore.certificates or ssl.keystore.certificate.chain and \
     ssl.keystore.key, or the librdkafka ssl.*.location files";

static ROWS: &[Row] = &[
    // ---- connection -------------------------------------------------------
    Row {
        key: "bootstrap.servers",
        aliases: &["metadata.broker.list"],
        target: Target::Handle(|b, k, v| Ok(b.bootstrap_servers(text(k, v)?))),
        doc: "`Kafka::builder(..)`",
    },
    Row {
        key: "client.id",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.client_id(text(k, v)?))),
        doc: "`KafkaBuilder::client_id`",
    },
    Row {
        key: "request.timeout.ms",
        aliases: &["socket.timeout.ms"],
        target: Target::Handle(|b, k, v| Ok(b.request_timeout(millis(k, v)?))),
        doc: "`KafkaBuilder::request_timeout`",
    },
    Row {
        key: "socket.connection.setup.timeout.ms",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.connect_timeout(millis(k, v)?))),
        doc: "`KafkaBuilder::connect_timeout`",
    },
    Row {
        key: "metadata.max.age.ms",
        aliases: &["topic.metadata.refresh.interval.ms"],
        target: Target::Handle(|b, k, v| Ok(b.metadata_max_age(millis(k, v)?))),
        doc: "`KafkaBuilder::metadata_max_age`",
    },
    Row {
        key: "metadata.max.idle.ms",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.metadata_topic_cache_ttl(Some(millis(k, v)?)))),
        doc: "`KafkaBuilder::metadata_topic_cache_ttl`",
    },
    Row {
        key: "bootstrap.resolve.timeout.ms",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.bootstrap_resolve_timeout(millis(k, v)?))),
        doc: "`KafkaBuilder::bootstrap_resolve_timeout`",
    },
    Row {
        key: "metadata.recovery.strategy",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.metadata_recovery_strategy(recovery(k, v)?))),
        doc: "`KafkaBuilder::metadata_recovery_strategy`",
    },
    Row {
        key: "metadata.recovery.rebootstrap.trigger.ms",
        aliases: &[],
        target: Target::Handle(
            |b, k, v| Ok(b.metadata_recovery_rebootstrap_trigger(millis(k, v)?)),
        ),
        doc: "`KafkaBuilder::metadata_recovery_rebootstrap_trigger`",
    },
    Row {
        key: "allow.auto.create.topics",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.allow_auto_create_topics(boolean(k, v)?))),
        doc: "`KafkaBuilder::allow_auto_create_topics`",
    },
    Row {
        key: "send.buffer.bytes",
        aliases: &["socket.send.buffer.bytes"],
        target: Target::Handle(|b, k, v| Ok(b.socket_send_buffer(buffer(k, v)?))),
        doc: "`KafkaBuilder::socket_send_buffer`",
    },
    Row {
        key: "receive.buffer.bytes",
        aliases: &["socket.receive.buffer.bytes"],
        target: Target::Handle(|b, k, v| Ok(b.socket_receive_buffer(buffer(k, v)?))),
        doc: "`KafkaBuilder::socket_receive_buffer`",
    },
    Row {
        key: "connections.max.idle.ms",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.connections_max_idle(Some(millis(k, v)?)))),
        doc: "`KafkaBuilder::connections_max_idle`",
    },
    Row {
        key: "max.in.flight.requests.per.connection",
        aliases: &["max.in.flight"],
        target: Target::Handle(|b, k, v| Ok(b.max_in_flight_requests(size(k, v)?))),
        doc: "`KafkaBuilder::max_in_flight_requests`",
    },
    Row {
        key: "socket.nagle.disable",
        aliases: &[],
        target: Target::Handle(|b, k, v| Ok(b.tcp_nodelay(boolean(k, v)?))),
        doc: "`KafkaBuilder::tcp_nodelay`",
    },
    Row {
        key: "client.dns.lookup",
        aliases: &[],
        target: Target::Handle(|b, k, v| {
            fixed(
                k,
                v,
                &["use_all_dns_ips"],
                "krafka always connects to every resolved address",
            )?;
            Ok(b)
        }),
        doc: "accepted: `use_all_dns_ips` is krafka's behaviour",
    },
    // ---- security ---------------------------------------------------------
    Row {
        key: "security.protocol",
        aliases: &[],
        target: Target::Security,
        doc: "`KafkaBuilder::security`",
    },
    Row {
        key: "sasl.mechanism",
        aliases: &["sasl.mechanisms"],
        target: Target::Security,
        doc: "`AuthConfig` constructor",
    },
    Row {
        key: "sasl.jaas.config",
        aliases: &[],
        target: Target::Security,
        doc: "PLAIN, SCRAM, OAUTHBEARER and MSK IAM login modules",
    },
    Row {
        key: "sasl.username",
        aliases: &[],
        target: Target::Security,
        doc: "PLAIN and SCRAM username",
    },
    Row {
        key: "sasl.password",
        aliases: &[],
        target: Target::Security,
        doc: "PLAIN and SCRAM password",
    },
    Row {
        key: "sasl.oauthbearer.token.endpoint.url",
        aliases: &[],
        target: Target::Security,
        doc: "`OidcTokenProvider::builder` (`oauth-oidc`)",
    },
    Row {
        key: "sasl.oauthbearer.client.credentials.client.id",
        aliases: &["sasl.oauthbearer.client.id"],
        target: Target::Security,
        doc: "`ClientCredentials::secret` (`oauth-oidc`)",
    },
    Row {
        key: "sasl.oauthbearer.client.credentials.client.secret",
        aliases: &["sasl.oauthbearer.client.secret"],
        target: Target::Security,
        doc: "`ClientCredentials::secret` (`oauth-oidc`)",
    },
    Row {
        key: "sasl.oauthbearer.scope",
        aliases: &[],
        target: Target::Security,
        doc: "`OidcTokenProviderBuilder::scope` (`oauth-oidc`)",
    },
    Row {
        key: "sasl.oauthbearer.assertion.file",
        aliases: &[],
        target: Target::Security,
        doc: "`AssertionSource::file`: a client assertion, or the jwt-bearer grant (`oauth-oidc`)",
    },
    Row {
        key: "sasl.oauthbearer.jwt.retriever.class",
        aliases: &[],
        target: Target::Security,
        doc: "accepted: `JwtBearerJwtRetriever` selects the jwt-bearer grant, `ClientCredentialsJwtRetriever` the default",
    },
    Row {
        key: "sasl.oauthbearer.assertion.private.key.file",
        aliases: &[
            "sasl.oauthbearer.assertion.private.key.passphrase",
            "sasl.oauthbearer.assertion.algorithm",
            "sasl.oauthbearer.assertion.template.file",
            "sasl.oauthbearer.assertion.claim.iss",
            "sasl.oauthbearer.assertion.claim.sub",
            "sasl.oauthbearer.assertion.claim.aud",
            "sasl.oauthbearer.assertion.claim.exp.seconds",
            "sasl.oauthbearer.assertion.claim.nbf.seconds",
            "sasl.oauthbearer.assertion.claim.jti.include",
        ],
        target: Target::Unsupported(PRE_SIGNED),
        doc: "refused: krafka sends pre-signed assertions",
    },
    Row {
        key: "sasl.oauthbearer.method",
        aliases: &[],
        target: Target::Handle(|b, k, v| {
            fixed(
                k,
                v,
                &["oidc"],
                "only oidc; a static token is AuthConfig::sasl_oauthbearer in code",
            )?;
            Ok(b)
        }),
        doc: "accepted: `oidc`",
    },
    Row {
        key: "sasl.login.callback.handler.class",
        aliases: &[],
        target: Target::Handle(|b, k, v| {
            fixed(
                k,
                v,
                &[
                    "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
                    "org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler",
                ],
                NO_JAVA_CLASSES,
            )?;
            Ok(b)
        }),
        doc: "accepted: the OAuth login handler, built in",
    },
    Row {
        key: "sasl.client.callback.handler.class",
        aliases: &[],
        target: Target::Handle(|b, k, v| {
            fixed(
                k,
                v,
                &["software.amazon.msk.auth.iam.IAMClientCallbackHandler"],
                NO_JAVA_CLASSES,
            )?;
            Ok(b)
        }),
        doc: "accepted: the MSK IAM handler, built in",
    },
    Row {
        key: "ssl.ca.location",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_ca_cert`",
    },
    Row {
        key: "ssl.truststore.location",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_ca_cert` (`ssl.truststore.type=PEM`)",
    },
    Row {
        key: "ssl.truststore.certificates",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_ca_cert_pem`",
    },
    Row {
        key: "ssl.truststore.type",
        aliases: &[],
        target: Target::Security,
        doc: "`PEM` only",
    },
    Row {
        key: "ssl.crl.location",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_crl` with `with_crl_leaf_only`",
    },
    Row {
        key: "ssl.certificate.location",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_client_cert`",
    },
    Row {
        key: "ssl.key.location",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_client_cert`",
    },
    Row {
        key: "ssl.keystore.certificate.chain",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_client_cert_pem`",
    },
    Row {
        key: "ssl.keystore.key",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_client_cert_pem`",
    },
    Row {
        key: "ssl.keystore.type",
        aliases: &[],
        target: Target::Security,
        doc: "`PEM` only",
    },
    Row {
        key: "ssl.key.password",
        aliases: &[],
        target: Target::Security,
        doc: "`TlsConfig::with_client_key_password` (`tls-encrypted-keys`)",
    },
    Row {
        key: "ssl.endpoint.identification.algorithm",
        aliases: &[],
        target: Target::Handle(|b, k, v| {
            fixed(
                k,
                v,
                &["https"],
                "hostname verification is turned off only in code, with TlsConfig::insecure",
            )?;
            Ok(b)
        }),
        doc: "accepted: `https`",
    },
    Row {
        key: "enable.ssl.certificate.verification",
        aliases: &[],
        target: Target::Handle(|b, k, v| {
            fixed(
                k,
                v,
                &["true"],
                "certificate verification is turned off only in code, with TlsConfig::insecure",
            )?;
            Ok(b)
        }),
        doc: "accepted: `true`",
    },
    // ---- producer ---------------------------------------------------------
    Row {
        key: "acks",
        aliases: &["request.required.acks"],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.acks(acks(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::acks`",
    },
    Row {
        key: "compression.type",
        aliases: &["compression.codec"],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.compression(compression(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::compression`",
    },
    Row {
        key: "compression.gzip.level",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.compression_level(level(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::compression_level`",
    },
    Row {
        key: "compression.zstd.level",
        aliases: &["compression.level"],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.compression_level(level(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::compression_level`",
    },
    Row {
        key: "batch.size",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.batch_size(size(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::batch_size`",
    },
    Row {
        key: "linger.ms",
        aliases: &["queue.buffering.max.ms"],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.linger(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::linger`",
    },
    Row {
        key: "delivery.timeout.ms",
        aliases: &["message.timeout.ms"],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.delivery_timeout(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::delivery_timeout`",
    },
    Row {
        key: "retry.backoff.ms",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.retry_backoff(millis(k, v)?))),
            admin: Some(|b, k, v| Ok(b.retry_backoff(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::retry_backoff`, `AdminClient::retry_backoff`",
    },
    Row {
        key: "max.request.size",
        aliases: &["message.max.bytes"],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.max_request_size(size(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::max_request_size`",
    },
    Row {
        key: "enable.idempotence",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.idempotent(boolean(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::idempotent`",
    },
    Row {
        key: "max.block.ms",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.max_block(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::max_block`",
    },
    Row {
        key: "buffer.memory",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.buffer_memory(size(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::buffer_memory`",
    },
    Row {
        key: "partitioner.rack.aware",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.partitioner_rack_aware(boolean(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::partitioner_rack_aware`",
    },
    Row {
        key: "partitioner.adaptive.partitioning.enable",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| {
                fixed(
                    k,
                    v,
                    &["true"],
                    "keyless records always avoid busy partitions; for a spread that ignores \
                     load set ProducerBuilder::partitioner(RoundRobinPartitioner::new())",
                )?;
                Ok(b)
            }),
            ..NO_ROLE
        }),
        doc: "`true` only; `partitioner(RoundRobinPartitioner::new())` ignores load",
    },
    Row {
        key: "transaction.timeout.ms",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.transaction_timeout(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::transaction_timeout`",
    },
    Row {
        key: "transaction.two.phase.commit.enable",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.two_phase_commit(boolean(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ProducerBuilder::two_phase_commit`",
    },
    // ---- consumer and share consumer --------------------------------------
    Row {
        key: "auto.offset.reset",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.auto_offset_reset(offset_reset(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::auto_offset_reset`",
    },
    Row {
        key: "enable.auto.commit",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.enable_auto_commit(boolean(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::enable_auto_commit`",
    },
    Row {
        key: "auto.commit.interval.ms",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.auto_commit_interval(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::auto_commit_interval`",
    },
    Row {
        key: "fetch.min.bytes",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.fetch_min_bytes(size(k, v)?))),
            share: Some(|b, k, v| Ok(b.fetch_min_bytes(size(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::fetch_min_bytes`, `ShareConsumerBuilder::fetch_min_bytes`",
    },
    Row {
        key: "fetch.max.bytes",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.fetch_max_bytes(size(k, v)?))),
            share: Some(|b, k, v| Ok(b.fetch_max_bytes(size(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::fetch_max_bytes`, `ShareConsumerBuilder::fetch_max_bytes`",
    },
    Row {
        key: "max.partition.fetch.bytes",
        aliases: &["fetch.message.max.bytes"],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.max_partition_fetch_bytes(size(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::max_partition_fetch_bytes`",
    },
    Row {
        key: "fetch.max.wait.ms",
        aliases: &["fetch.wait.max.ms"],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.fetch_max_wait(millis(k, v)?))),
            share: Some(|b, k, v| Ok(b.fetch_max_wait(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::fetch_max_wait`, `ShareConsumerBuilder::fetch_max_wait`",
    },
    Row {
        key: "max.poll.records",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.max_poll_records(size(k, v)?))),
            share: Some(|b, k, v| Ok(b.max_poll_records(size(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::max_poll_records`, `ShareConsumerBuilder::max_poll_records`",
    },
    Row {
        key: "max.poll.interval.ms",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.max_poll_interval(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::max_poll_interval`",
    },
    Row {
        key: "session.timeout.ms",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.session_timeout(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::session_timeout`",
    },
    Row {
        key: "heartbeat.interval.ms",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.heartbeat_interval(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::heartbeat_interval`",
    },
    Row {
        key: "isolation.level",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.isolation_level(isolation(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::isolation_level`",
    },
    Row {
        key: "partition.assignment.strategy",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.partition_assignment_strategies(strategies(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::partition_assignment_strategies`",
    },
    Row {
        key: "group.protocol",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.group_protocol(group_protocol(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::group_protocol`",
    },
    Row {
        key: "group.remote.assignor",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.group_remote_assignor(text(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::group_remote_assignor`",
    },
    Row {
        key: "group.instance.id",
        aliases: &[],
        target: Target::Role(Roles {
            consumer: Some(|b, k, v| Ok(b.group_instance_id(text(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ConsumerBuilder::group_instance_id`",
    },
    Row {
        key: "client.rack",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.client_rack(text(k, v)?))),
            consumer: Some(|b, k, v| Ok(b.client_rack(text(k, v)?))),
            share: Some(|b, k, v| Ok(b.client_rack(text(k, v)?))),
            admin: None,
        }),
        doc: "`client_rack` on the producer, consumer and share consumer",
    },
    Row {
        key: "share.acknowledgement.mode",
        aliases: &[],
        target: Target::Role(Roles {
            share: Some(|b, k, v| Ok(b.acknowledgement_mode(ack_mode(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ShareConsumerBuilder::acknowledgement_mode`",
    },
    Row {
        key: "share.acquire.mode",
        aliases: &[],
        target: Target::Role(Roles {
            share: Some(|b, k, v| Ok(b.acquire_mode(acquire_mode(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`ShareConsumerBuilder::acquire_mode`",
    },
    // ---- admin and every client -------------------------------------------
    Row {
        key: "default.api.timeout.ms",
        aliases: &[],
        target: Target::Role(Roles {
            admin: Some(|b, k, v| Ok(b.default_api_timeout(millis(k, v)?))),
            ..NO_ROLE
        }),
        doc: "`AdminClient::default_api_timeout`",
    },
    Row {
        key: "enable.metrics.push",
        aliases: &[],
        target: Target::Role(Roles {
            producer: Some(|b, k, v| Ok(b.metrics_push(boolean(k, v)?))),
            consumer: Some(|b, k, v| Ok(b.metrics_push(boolean(k, v)?))),
            share: Some(|b, k, v| Ok(b.metrics_push(boolean(k, v)?))),
            admin: Some(|b, k, v| Ok(b.metrics_push(boolean(k, v)?))),
        }),
        doc: "`metrics_push` on every client",
    },
    // ---- read by the application ------------------------------------------
    Row {
        key: "group.id",
        aliases: &[],
        target: Target::Application("pass it to Kafka::consumer or Kafka::share_consumer"),
        doc: "skipped: pass it to `Kafka::consumer`",
    },
    Row {
        key: "transactional.id",
        aliases: &[],
        target: Target::Application("pass it to ProducerBuilder::build_transactional"),
        doc: "skipped: pass it to `build_transactional`",
    },
    Row {
        key: "key.serializer",
        aliases: &["value.serializer"],
        target: Target::Application("serialize in the application, or see krafka::serdes"),
        doc: "skipped: serialize in the application",
    },
    Row {
        key: "key.deserializer",
        aliases: &["value.deserializer"],
        target: Target::Application("set ConsumerBuilder::key_deserializer or value_deserializer"),
        doc: "skipped: `ConsumerBuilder::key_deserializer`",
    },
    // ---- refused, with the alternative ------------------------------------
    Row {
        key: "retries",
        aliases: &["message.send.max.retries"],
        target: Target::Unsupported("retries are bounded by delivery.timeout.ms alone"),
        doc: "use `delivery.timeout.ms`",
    },
    Row {
        key: "batch.num.messages",
        aliases: &[],
        target: Target::Unsupported("batches are bounded in bytes: use batch.size"),
        doc: "use `batch.size`",
    },
    Row {
        key: "queue.buffering.max.messages",
        aliases: &["queue.buffering.max.kbytes"],
        target: Target::Unsupported("the producer buffer is bounded in bytes: use buffer.memory"),
        doc: "use `buffer.memory`",
    },
    Row {
        key: "compression.lz4.level",
        aliases: &[],
        target: Target::Unsupported("LZ4 has no level in krafka"),
        doc: "unsupported",
    },
    Row {
        key: "partitioner.availability.timeout.ms",
        aliases: &[],
        target: Target::Unsupported(
            "a partition counts as busy while a batch is unresolved; there is no timeout to set",
        ),
        doc: "refused: a partition is busy while a batch is unresolved",
    },
    Row {
        key: "partitioner.class",
        aliases: &["interceptor.classes"],
        target: Target::Unsupported(NO_JAVA_CLASSES),
        doc: "`partitioner` / `interceptor` in code",
    },
    Row {
        key: "sasl.kerberos.service.name",
        aliases: &["sasl.kerberos.principal", "sasl.kerberos.keytab"],
        target: Target::Unsupported("GSSAPI (Kerberos) is out of scope"),
        doc: "unsupported",
    },
    Row {
        key: "ssl.keystore.location",
        aliases: &["ssl.keystore.password", "ssl.truststore.password"],
        target: Target::Unsupported(PEM_ONLY),
        doc: "use the PEM keys",
    },
];

// ---------------------------------------------------------------------------
// Security: the handle's security keys, assembled at `connect`.
// ---------------------------------------------------------------------------

/// The [`AuthConfig`] the security keys describe, or `None` without any.
///
/// # Errors
///
/// [`KrafkaError::Config`] naming the key for an invalid or missing value,
/// and for a key the chosen protocol or mechanism would ignore.
pub(crate) fn security(props: &Properties) -> Result<Option<AuthConfig>> {
    if props.is_empty() {
        return Ok(None);
    }
    let protocol = props.get("security.protocol").map_or_else(
        || "PLAINTEXT".to_string(),
        |p| p.trim().to_ascii_uppercase(),
    );
    let (sasl, tls) = match protocol.as_str() {
        "PLAINTEXT" => (false, false),
        "SSL" => (false, true),
        "SASL_PLAINTEXT" => (true, false),
        "SASL_SSL" => (true, true),
        _ => {
            return Err(invalid(
                "security.protocol",
                "PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL",
            ));
        }
    };
    // Java ignores these under a protocol that does not use them, so a
    // credential or a CA bundle silently goes unused.
    for (key, _) in props.iter() {
        if !sasl && key.starts_with("sasl.") {
            return Err(KrafkaError::config(format!(
                "{key} needs security.protocol SASL_PLAINTEXT or SASL_SSL"
            )));
        }
        if !tls && key.starts_with("ssl.") {
            return Err(KrafkaError::config(format!(
                "{key} needs security.protocol SSL or SASL_SSL"
            )));
        }
    }
    let config = if sasl {
        sasl_config(props, tls)?
    } else {
        AuthConfig::plaintext()
    };
    Ok(Some(if tls {
        config.with_tls(tls_config(props)?)
    } else {
        config
    }))
}

fn sasl_config(props: &Properties, tls: bool) -> Result<AuthConfig> {
    let mechanism = props
        .get("sasl.mechanism")
        .map(|m| m.trim().to_ascii_uppercase())
        .ok_or_else(|| {
            KrafkaError::config(
                "a SASL security.protocol needs sasl.mechanism (GSSAPI is not supported)",
            )
        })?;
    let jaas = props.get("sasl.jaas.config").map(Jaas::parse).transpose()?;
    let (module, allowed): (&str, &[&str]) = match mechanism.as_str() {
        "PLAIN" => (PLAIN_MODULE, &["sasl.username", "sasl.password"]),
        "SCRAM-SHA-256" | "SCRAM-SHA-512" => (SCRAM_MODULE, &["sasl.username", "sasl.password"]),
        "OAUTHBEARER" => (
            OAUTH_MODULE,
            &[
                "sasl.oauthbearer.token.endpoint.url",
                "sasl.oauthbearer.client.credentials.client.id",
                "sasl.oauthbearer.client.credentials.client.secret",
                "sasl.oauthbearer.scope",
                "sasl.oauthbearer.assertion.file",
                "sasl.oauthbearer.jwt.retriever.class",
            ],
        ),
        "AWS_MSK_IAM" => (MSK_MODULE, &[]),
        "GSSAPI" => {
            return Err(KrafkaError::config(
                "sasl.mechanism GSSAPI (Kerberos) is not supported",
            ));
        }
        _ => {
            return Err(invalid(
                "sasl.mechanism",
                "PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER or AWS_MSK_IAM",
            ));
        }
    };
    for (key, _) in props.iter() {
        let general = matches!(
            key,
            "security.protocol" | "sasl.mechanism" | "sasl.jaas.config"
        );
        if key.starts_with("sasl.") && !general && !allowed.contains(&key) {
            return Err(KrafkaError::config(format!(
                "{key} does not apply to sasl.mechanism {mechanism}"
            )));
        }
    }
    if let Some(jaas) = &jaas
        && jaas.module != module
    {
        return Err(KrafkaError::config(format!(
            "sasl.jaas.config: sasl.mechanism {mechanism} needs the {} login module",
            module.rsplit('.').next().unwrap_or(module)
        )));
    }
    match mechanism.as_str() {
        "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512" => {
            let from_keys = (props.get("sasl.username"), props.get("sasl.password"));
            let (username, password) = match (&jaas, from_keys) {
                (Some(_), (Some(_), _) | (_, Some(_))) => {
                    return Err(KrafkaError::config(
                        "set the credentials in sasl.jaas.config or in sasl.username and \
                         sasl.password, not both",
                    ));
                }
                (Some(jaas), _) => (
                    jaas.option("username", &["password"])?,
                    jaas.option("password", &["username"])?,
                ),
                (None, (Some(u), Some(p))) => {
                    (Zeroizing::new(u.to_string()), Zeroizing::new(p.to_string()))
                }
                (None, _) => {
                    return Err(KrafkaError::config(format!(
                        "sasl.mechanism {mechanism} needs sasl.jaas.config or sasl.username and \
                         sasl.password"
                    )));
                }
            };
            Ok(match mechanism.as_str() {
                "PLAIN" => AuthConfig::sasl_plain(username.as_str(), password.as_str()),
                "SCRAM-SHA-256" => {
                    AuthConfig::sasl_scram_sha256(username.as_str(), password.as_str())
                }
                _ => AuthConfig::sasl_scram_sha512(username.as_str(), password.as_str()),
            })
        }
        "OAUTHBEARER" => oidc(props, jaas.as_ref()),
        _ => {
            if let Some(jaas) = &jaas {
                jaas.option_free()?;
            }
            if !tls {
                return Err(KrafkaError::config(
                    "sasl.mechanism AWS_MSK_IAM needs security.protocol SASL_SSL",
                ));
            }
            #[cfg(feature = "aws-msk")]
            {
                Ok(AuthConfig::aws_msk_iam_auto())
            }
            #[cfg(not(feature = "aws-msk"))]
            {
                Ok(AuthConfig::aws_msk_iam_with_credentials(
                    crate::auth::AwsMskIamCredentials::from_env()?,
                ))
            }
        }
    }
}

#[cfg(feature = "oauth-oidc")]
fn oidc(props: &Properties, jaas: Option<&Jaas>) -> Result<AuthConfig> {
    use crate::auth::{AssertionSource, ClientCredentials, OidcTokenProvider};

    let endpoint = props
        .get("sasl.oauthbearer.token.endpoint.url")
        .ok_or_else(|| {
            KrafkaError::config(
                "sasl.mechanism OAUTHBEARER needs sasl.oauthbearer.token.endpoint.url; a static \
                 token is AuthConfig::sasl_oauthbearer in code",
            )
        })?;
    let pick = |key: &str, option: &str| -> Option<Zeroizing<String>> {
        props
            .get(key)
            .map(|v| Zeroizing::new(v.trim().to_string()))
            .or_else(|| jaas.and_then(|j| j.get(option)))
    };
    let jwt_bearer = match props
        .get("sasl.oauthbearer.jwt.retriever.class")
        .map(|class| class.trim())
    {
        None => false,
        Some(class) if class.ends_with("JwtBearerJwtRetriever") => true,
        Some(class)
            if class.ends_with("ClientCredentialsJwtRetriever")
                || class.ends_with("DefaultJwtRetriever") =>
        {
            false
        }
        Some(_) => {
            return Err(invalid(
                "sasl.oauthbearer.jwt.retriever.class",
                "JwtBearerJwtRetriever or ClientCredentialsJwtRetriever",
            ));
        }
    };
    let assertion = props
        .get("sasl.oauthbearer.assertion.file")
        .map(|path| AssertionSource::file(path.trim()));
    let id = pick("sasl.oauthbearer.client.credentials.client.id", "clientId");
    let secret = pick(
        "sasl.oauthbearer.client.credentials.client.secret",
        "clientSecret",
    );
    let mut builder = OidcTokenProvider::builder(endpoint.trim());
    if jwt_bearer {
        let assertion = assertion.ok_or_else(|| {
            KrafkaError::config("JwtBearerJwtRetriever needs sasl.oauthbearer.assertion.file")
        })?;
        builder = builder.jwt_bearer(assertion);
        builder = match (id, secret) {
            (Some(id), Some(secret)) => {
                builder.credentials(ClientCredentials::secret(id.as_str(), secret.as_str()))
            }
            (Some(id), None) => builder.client_id(id.as_str()),
            (None, None) => builder,
            (None, Some(_)) => {
                return Err(KrafkaError::config(
                    "sasl.oauthbearer.client.credentials.client.secret needs \
                     sasl.oauthbearer.client.credentials.client.id",
                ));
            }
        };
    } else if let Some(assertion) = assertion {
        if secret.is_some() {
            return Err(KrafkaError::config(
                "set either sasl.oauthbearer.assertion.file or \
                 sasl.oauthbearer.client.credentials.client.secret, not both",
            ));
        }
        builder = builder.credentials(ClientCredentials::assertion(assertion));
        if let Some(id) = id {
            builder = builder.client_id(id.as_str());
        }
    } else {
        let id = id.ok_or_else(|| {
            KrafkaError::config(
                "sasl.mechanism OAUTHBEARER needs sasl.oauthbearer.client.credentials.client.id \
                 or sasl.oauthbearer.assertion.file",
            )
        })?;
        let secret = secret.ok_or_else(|| {
            KrafkaError::config(
                "sasl.mechanism OAUTHBEARER needs sasl.oauthbearer.client.credentials.client.secret",
            )
        })?;
        builder = builder.credentials(ClientCredentials::secret(id.as_str(), secret.as_str()));
    }
    if let Some(scope) = pick("sasl.oauthbearer.scope", "scope") {
        builder = builder.scope(scope.as_str());
    }
    for (key, value) in jaas.map_or(&[][..], |j| j.options.as_slice()) {
        if let Some(extension) = key.strip_prefix("extension_") {
            builder = builder.sasl_extension(extension, value.as_str());
        } else if !matches!(key.as_str(), "clientId" | "clientSecret" | "scope") {
            return Err(KrafkaError::config(format!(
                "sasl.jaas.config: option {key} is not supported"
            )));
        }
    }
    Ok(AuthConfig::sasl_oauthbearer_cache(
        builder.build()?.into_cache(),
    ))
}

#[cfg(not(feature = "oauth-oidc"))]
fn oidc(_props: &Properties, _jaas: Option<&Jaas>) -> Result<AuthConfig> {
    Err(KrafkaError::config(
        "sasl.mechanism OAUTHBEARER from properties needs the oauth-oidc feature",
    ))
}

fn tls_config(props: &Properties) -> Result<TlsConfig> {
    for key in ["ssl.truststore.type", "ssl.keystore.type"] {
        if props
            .get(key)
            .is_some_and(|t| !t.trim().eq_ignore_ascii_case("PEM"))
        {
            return Err(KrafkaError::config(format!("{key}: {PEM_ONLY}")));
        }
    }
    let mut tls = TlsConfig::new();
    let ca_sources = [
        "ssl.ca.location",
        "ssl.truststore.location",
        "ssl.truststore.certificates",
    ];
    if ca_sources.iter().filter(|k| props.get(k).is_some()).count() > 1 {
        return Err(KrafkaError::config(
            "set one of ssl.ca.location, ssl.truststore.location and ssl.truststore.certificates",
        ));
    }
    if let Some(path) = props.get("ssl.ca.location") {
        tls = tls.with_ca_cert(path.trim());
    }
    if let Some(path) = props.get("ssl.truststore.location") {
        if props.get("ssl.truststore.type").is_none() {
            return Err(KrafkaError::config(
                "ssl.truststore.location needs ssl.truststore.type=PEM: krafka reads PEM only",
            ));
        }
        tls = tls.with_ca_cert(path.trim());
    }
    if let Some(pem) = props.get("ssl.truststore.certificates") {
        tls = tls.with_ca_cert_pem(normalize_pem(pem));
    }
    if let Some(path) = props.get("ssl.crl.location") {
        // librdkafka checks the broker's own certificate only.
        tls = tls.with_crl(path.trim()).with_crl_leaf_only();
    }

    let files = (
        props.get("ssl.certificate.location"),
        props.get("ssl.key.location"),
    );
    let inline = (
        props.get("ssl.keystore.certificate.chain"),
        props.get("ssl.keystore.key"),
    );
    let has_key = match (files, inline) {
        ((Some(_), _) | (_, Some(_)), (Some(_), _) | (_, Some(_))) => {
            return Err(KrafkaError::config(
                "set the client certificate as files (ssl.certificate.location and \
                 ssl.key.location) or inline (ssl.keystore.certificate.chain and \
                 ssl.keystore.key), not both",
            ));
        }
        ((Some(cert), Some(key)), _) => {
            tls = tls.with_client_cert(cert.trim(), key.trim());
            true
        }
        (_, (Some(chain), Some(key))) => {
            tls =
                tls.with_client_cert_pem(normalize_pem(chain), Zeroizing::new(normalize_pem(key)));
            true
        }
        ((Some(_), None), _) => return Err(half("ssl.certificate.location", "ssl.key.location")),
        ((None, Some(_)), _) => return Err(half("ssl.key.location", "ssl.certificate.location")),
        (_, (Some(_), None)) => {
            return Err(half("ssl.keystore.certificate.chain", "ssl.keystore.key"));
        }
        (_, (None, Some(_))) => {
            return Err(half("ssl.keystore.key", "ssl.keystore.certificate.chain"));
        }
        ((None, None), (None, None)) => false,
    };
    if let Some(password) = props.get("ssl.key.password") {
        if !has_key {
            return Err(KrafkaError::config(
                "ssl.key.password needs the client key it decrypts",
            ));
        }
        #[cfg(feature = "tls-encrypted-keys")]
        {
            tls = tls.with_client_key_password(password);
        }
        #[cfg(not(feature = "tls-encrypted-keys"))]
        {
            let _ = password;
            return Err(KrafkaError::config(
                "ssl.key.password needs the tls-encrypted-keys feature",
            ));
        }
    }
    Ok(tls)
}

fn half(set: &str, missing: &str) -> KrafkaError {
    KrafkaError::config(format!("{set} needs {missing}"))
}

/// PEM text with each block on its own lines. A properties value often holds
/// a whole block on one line (continuation lines are joined without a
/// newline); the PEM reader needs the armour lines separate.
fn normalize_pem(text: &str) -> Vec<u8> {
    let mut out = String::with_capacity(text.len() + 64);
    let mut rest = text;
    while let Some(start) = rest.find("-----BEGIN ") {
        let after = &rest[start + "-----BEGIN ".len()..];
        let Some(label_end) = after.find("-----") else {
            break;
        };
        let label = &after[..label_end];
        let body_and_rest = &after[label_end + 5..];
        let footer = format!("-----END {label}-----");
        let Some(body_end) = body_and_rest.find(&footer) else {
            break;
        };
        out.push_str("-----BEGIN ");
        out.push_str(label);
        out.push_str("-----\n");
        out.extend(
            body_and_rest[..body_end]
                .chars()
                .filter(|c| !c.is_whitespace()),
        );
        out.push('\n');
        out.push_str(&footer);
        out.push('\n');
        rest = &body_and_rest[body_end + footer.len()..];
    }
    if out.is_empty() {
        // Not PEM: let the TLS layer report it.
        return text.as_bytes().to_vec();
    }
    out.into_bytes()
}

const PLAIN_MODULE: &str = "org.apache.kafka.common.security.plain.PlainLoginModule";
const SCRAM_MODULE: &str = "org.apache.kafka.common.security.scram.ScramLoginModule";
const OAUTH_MODULE: &str = "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule";
const MSK_MODULE: &str = "software.amazon.msk.auth.iam.IAMLoginModule";

/// A parsed `sasl.jaas.config`: `Module flag key="value" …;`.
struct Jaas {
    module: String,
    options: Vec<(String, Zeroizing<String>)>,
}

impl Jaas {
    fn parse(text: &str) -> Result<Self> {
        let malformed = || {
            invalid(
                "sasl.jaas.config",
                "<LoginModule> required key=\"value\" … ;",
            )
        };
        let mut chars = text.trim().chars().peekable();
        let word = |chars: &mut std::iter::Peekable<std::str::Chars<'_>>| {
            while chars.next_if(|c| c.is_whitespace()).is_some() {}
            let mut out = String::new();
            while let Some(c) = chars.next_if(|c| !c.is_whitespace() && *c != ';' && *c != '=') {
                out.push(c);
            }
            out
        };
        let module = word(&mut chars);
        let flag = word(&mut chars);
        if module.is_empty()
            || !matches!(
                flag.as_str(),
                "required" | "requisite" | "sufficient" | "optional"
            )
        {
            return Err(malformed());
        }
        let mut options = Vec::new();
        loop {
            let key = word(&mut chars);
            if key.is_empty() {
                while chars.next_if(|c| c.is_whitespace()).is_some() {}
                if chars.next() == Some(';') && chars.all(char::is_whitespace) {
                    break;
                }
                return Err(malformed());
            }
            while chars.next_if(|c| c.is_whitespace()).is_some() {}
            if chars.next() != Some('=') {
                return Err(malformed());
            }
            while chars.next_if(|c| c.is_whitespace()).is_some() {}
            let mut value = Zeroizing::new(String::new());
            match chars.peek().copied() {
                Some(quote @ ('"' | '\'')) => {
                    chars.next();
                    let mut closed = false;
                    while let Some(c) = chars.next() {
                        match c {
                            '\\' => {
                                if let Some(escaped) = chars.next() {
                                    value.push(escaped);
                                }
                            }
                            c if c == quote => {
                                closed = true;
                                break;
                            }
                            c => value.push(c),
                        }
                    }
                    if !closed {
                        return Err(malformed());
                    }
                }
                _ => {
                    while let Some(c) = chars.next_if(|c| !c.is_whitespace() && *c != ';') {
                        value.push(c);
                    }
                }
            }
            options.push((key, value));
        }
        Ok(Self { module, options })
    }

    fn get(&self, name: &str) -> Option<Zeroizing<String>> {
        self.options
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    }

    /// The option `name`, refusing options outside `name` and `others`.
    fn option(&self, name: &str, others: &[&str]) -> Result<Zeroizing<String>> {
        if let Some((key, _)) = self
            .options
            .iter()
            .find(|(k, _)| k != name && !others.contains(&k.as_str()))
        {
            return Err(KrafkaError::config(format!(
                "sasl.jaas.config: option {key} is not supported"
            )));
        }
        self.get(name)
            .ok_or_else(|| KrafkaError::config(format!("sasl.jaas.config: missing option {name}")))
    }

    fn option_free(&self) -> Result<()> {
        match self.options.first() {
            Some((key, _)) => Err(KrafkaError::config(format!(
                "sasl.jaas.config: option {key} is not supported; configure AWS through its \
                 environment or profile"
            ))),
            None => Ok(()),
        }
    }
}

// ---------------------------------------------------------------------------
// The migration guide's table
// ---------------------------------------------------------------------------

/// The Markdown table of every key, as the migration guide carries it.
#[cfg(test)]
pub(crate) fn guide_table() -> String {
    let mut out = String::from("| Property | Also accepted | krafka |\n|---|---|---|\n");
    for row in ROWS {
        let aliases = if row.aliases.is_empty() {
            "—".to_string()
        } else {
            row.aliases
                .iter()
                .map(|a| format!("`{a}`"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        out.push_str(&format!("| `{}` | {aliases} | {} |\n", row.key, row.doc));
    }
    out.push_str(&format!(
        "| `{}` | `basic.auth.*`, `bearer.auth.*` | {} |\n",
        SERDE_ROW.key, SERDE_ROW.doc
    ));
    out
}

#[cfg(test)]
#[path = "properties_tests.rs"]
mod tests;
