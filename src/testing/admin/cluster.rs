//! Cluster-wide state: configs, ACLs, client quotas, SCRAM credentials,
//! delegation tokens and the metadata quorum.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Bytes, BytesMut};

use super::Cx;
use crate::error::{ErrorCode, Result};
use crate::protocol::ApiKey;
use crate::testing::state::{AclEntry, ClusterState, FakeDelegationToken, QuotaEntity};

// ---------------------------------------------------------------------------
// Configs
// ---------------------------------------------------------------------------

const TOPIC: i8 = 2;
const GROUP: i8 = 32;
const BROKER: i8 = 4;
const BROKER_LOGGER: i8 = 8;
const CLIENT_METRICS: i8 = 16;

/// `ConfigSource` values.
const SOURCE_DYNAMIC_TOPIC: i8 = 1;
const SOURCE_DYNAMIC_BROKER: i8 = 2;
const SOURCE_DYNAMIC_DEFAULT_BROKER: i8 = 3;
const SOURCE_DEFAULT: i8 = 5;
const SOURCE_GROUP: i8 = 8;

/// `ConfigType` values.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Boolean = 1,
    String = 2,
    Int = 3,
    Long = 5,
    List = 7,
}

/// The topic configs the fake knows, with Kafka's defaults.
const TOPIC_CONFIGS: &[(&str, &str, Kind)] = &[
    ("cleanup.policy", "delete", Kind::List),
    ("compression.type", "producer", Kind::String),
    ("max.message.bytes", "1048588", Kind::Int),
    ("message.timestamp.type", "CreateTime", Kind::String),
    ("min.insync.replicas", "1", Kind::Int),
    ("retention.bytes", "-1", Kind::Long),
    ("retention.ms", "604800000", Kind::Long),
    ("segment.bytes", "1073741824", Kind::Int),
    ("unclean.leader.election.enable", "false", Kind::Boolean),
];

/// The dynamically updatable broker configs the fake knows.
const BROKER_CONFIGS: &[(&str, &str, Kind)] = &[
    ("compression.type", "producer", Kind::String),
    ("log.cleaner.threads", "1", Kind::Int),
    ("log.retention.ms", "604800000", Kind::Long),
    ("message.max.bytes", "1048588", Kind::Int),
    ("num.io.threads", "8", Kind::Int),
    ("num.network.threads", "3", Kind::Int),
];

/// The group configs the fake knows.
const GROUP_CONFIGS: &[(&str, &str, Kind)] = &[
    ("consumer.heartbeat.interval.ms", "5000", Kind::Int),
    ("consumer.session.timeout.ms", "45000", Kind::Int),
    ("share.auto.offset.reset", "latest", Kind::String),
    ("share.record.lock.duration.ms", "30000", Kind::Int),
    ("streams.heartbeat.interval.ms", "5000", Kind::Int),
    ("streams.session.timeout.ms", "45000", Kind::Int),
];

/// A resource's known configs: name, default and type.
type Table = &'static [(&'static str, &'static str, Kind)];

/// A refusal: the error code and its message.
type Refusal = (ErrorCode, String);

/// One config as `DescribeConfigs` reports it.
struct Described {
    name: &'static str,
    value: String,
    source: i8,
    kind: Kind,
    /// Lower-precedence values, most specific first.
    synonyms: Vec<(String, String, i8)>,
}

fn kind_ok(kind: Kind, value: &str) -> bool {
    match kind {
        Kind::Boolean => matches!(value, "true" | "false"),
        Kind::Int => value.parse::<i32>().is_ok(),
        Kind::Long => value.parse::<i64>().is_ok(),
        Kind::String | Kind::List => true,
    }
}

/// The config table for a resource, or the error refusing it.
fn table(
    cx: &Cx<'_>,
    resource_type: i8,
    name: &str,
    alter: bool,
) -> std::result::Result<Table, Refusal> {
    match resource_type {
        TOPIC if !cx.state.topics.contains_key(name) => Err((
            ErrorCode::UnknownTopicOrPartition,
            format!("Topic {name} does not exist."),
        )),
        TOPIC => Ok(TOPIC_CONFIGS),
        GROUP if name.is_empty() => Err((ErrorCode::InvalidRequest, "Group name is empty.".into())),
        GROUP => Ok(GROUP_CONFIGS),
        BROKER => {
            let known = name.is_empty()
                || name.parse::<i32>().is_ok_and(|id| {
                    if alter {
                        cx.state.brokers.iter().any(|b| b.node_id == id)
                    } else {
                        id == cx.node_id
                    }
                });
            if known {
                Ok(BROKER_CONFIGS)
            } else {
                Err((
                    ErrorCode::InvalidRequest,
                    format!("Unexpected broker id {name}."),
                ))
            }
        }
        BROKER_LOGGER if !alter => Ok(&[]),
        other => Err((
            ErrorCode::InvalidRequest,
            format!("The fake broker does not serve configs for resource type {other}."),
        )),
    }
}

fn describe(state: &ClusterState, resource_type: i8, name: &str, table: Table) -> Vec<Described> {
    let empty = BTreeMap::new();
    table
        .iter()
        .map(|&(key, default, kind)| {
            let mut layers: Vec<(String, i8)> = Vec::new();
            match resource_type {
                TOPIC => {
                    if let Some(v) = state.topics.get(name).and_then(|t| t.configs.get(key)) {
                        layers.push((v.clone(), SOURCE_DYNAMIC_TOPIC));
                    }
                }
                GROUP => {
                    if let Some(v) = state.group_configs.get(name).unwrap_or(&empty).get(key) {
                        layers.push((v.clone(), SOURCE_GROUP));
                    }
                }
                _ => {
                    if let Some(v) = state
                        .broker_configs
                        .get(name)
                        .filter(|_| !name.is_empty())
                        .and_then(|c| c.get(key))
                    {
                        layers.push((v.clone(), SOURCE_DYNAMIC_BROKER));
                    }
                    if let Some(v) = state.broker_configs.get("").and_then(|c| c.get(key)) {
                        layers.push((v.clone(), SOURCE_DYNAMIC_DEFAULT_BROKER));
                    }
                }
            }
            layers.push((default.to_string(), SOURCE_DEFAULT));
            let (value, source) = layers.first().cloned().unwrap_or_default();
            Described {
                name: key,
                value,
                source,
                kind,
                synonyms: layers
                    .into_iter()
                    .map(|(v, s)| (key.to_string(), v, s))
                    .collect(),
            }
        })
        .collect()
}

/// `DescribeConfigs` v1–v4: topic, broker and group configs with Kafka's
/// defaults, and which layer each value comes from.
pub(super) fn describe_configs(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let resources = r.array(|r| {
        let resource_type = r.i8()?;
        let name = r.string()?;
        let keys = r.nullable_array(|r| r.string())?;
        r.tags()?;
        Ok((resource_type, name, keys))
    })?;
    let include_synonyms = r.bool()?;
    if cx.version >= 3 {
        r.bool()?; // include_documentation: the fake has none
    }
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(resources.len())?;
    for (resource_type, name, keys) in &resources {
        if *resource_type == TOPIC {
            cx.scope.topic(name);
        }
        let configs = match cx
            .forced
            .map(|c| (c, String::new()))
            .map_or_else(|| table(cx, *resource_type, name, false), Err)
        {
            Ok(table) => Ok(describe(cx.state, *resource_type, name, table)),
            Err(e) => Err(e),
        };
        match &configs {
            Ok(_) => {
                w.error(ErrorCode::None);
                w.nullable_string(None)?;
            }
            Err((code, message)) => {
                w.error(*code);
                w.nullable_string((!message.is_empty()).then_some(message.as_str()))?;
            }
        }
        w.i8(*resource_type);
        w.string(name)?;
        let configs: Vec<&Described> = configs
            .as_ref()
            .map(|c| {
                c.iter()
                    .filter(|d| keys.as_ref().is_none_or(|k| k.iter().any(|k| k == d.name)))
                    .collect()
            })
            .unwrap_or_default();
        w.len(configs.len())?;
        for d in configs {
            w.string(d.name)?;
            w.nullable_string(Some(&d.value))?;
            w.bool(false); // read_only
            w.i8(d.source);
            w.bool(false); // is_sensitive
            let synonyms = if include_synonyms {
                &d.synonyms[..]
            } else {
                &[]
            };
            w.len(synonyms.len())?;
            for (key, value, source) in synonyms {
                w.string(key)?;
                w.nullable_string(Some(value))?;
                w.i8(*source);
                w.tags()?;
            }
            if cx.version >= 3 {
                w.i8(d.kind as i8);
                w.nullable_string(None)?;
            }
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `IncrementalAlterConfigs` v0–v1, on the controller: `SET`, `DELETE`,
/// `APPEND` and `SUBTRACT` on topic, broker and group configs, each
/// resource all-or-nothing.
pub(super) fn incremental_alter_configs(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let resources = r.array(|r| {
        let resource_type = r.i8()?;
        let name = r.string()?;
        let ops = r.array(|r| {
            let key = r.string()?;
            let op = r.i8()?;
            let value = r.nullable_string()?;
            r.tags()?;
            Ok((key, op, value))
        })?;
        r.tags()?;
        Ok((resource_type, name, ops))
    })?;
    let validate_only = r.bool()?;
    r.tags()?;

    let controller = cx.controller_error();
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(resources.len())?;
    for (resource_type, name, ops) in &resources {
        if *resource_type == TOPIC {
            cx.scope.topic(name);
        }
        let result = match controller {
            Some(code) => Err((code, String::new())),
            None => table(cx, *resource_type, name, true)
                .and_then(|table| alter(cx.state, *resource_type, name, table, ops, validate_only)),
        };
        let (code, message) = result.err().unwrap_or((ErrorCode::None, String::new()));
        w.error(code);
        w.nullable_string((!message.is_empty()).then_some(message.as_str()))?;
        w.i8(*resource_type);
        w.string(name)?;
        w.tags()?;
    }
    w.tags()
}

fn alter(
    state: &mut ClusterState,
    resource_type: i8,
    name: &str,
    table: Table,
    ops: &[(String, i8, Option<String>)],
    validate_only: bool,
) -> std::result::Result<(), Refusal> {
    let current = match resource_type {
        TOPIC => state.topics.get(name).map(|t| t.configs.clone()),
        GROUP => state.group_configs.get(name).cloned(),
        _ => state.broker_configs.get(name).cloned(),
    }
    .unwrap_or_default();
    let mut next = current;
    let mut seen = BTreeSet::new();
    for (key, op, value) in ops {
        if !seen.insert(key.as_str()) {
            return Err((
                ErrorCode::InvalidRequest,
                format!("Duplicate config key {key}."),
            ));
        }
        let Some(&(_, default, kind)) = table.iter().find(|(k, _, _)| k == key) else {
            return Err((
                ErrorCode::InvalidConfig,
                format!("Unknown config name {key}."),
            ));
        };
        let list = |v: Option<&String>| -> Vec<String> {
            v.map(String::as_str)
                .unwrap_or(default)
                .split(',')
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        };
        match op {
            0 => {
                let Some(value) = value.as_ref().filter(|v| kind_ok(kind, v)) else {
                    return Err((
                        ErrorCode::InvalidConfig,
                        format!("Invalid value {value:?} for {key}."),
                    ));
                };
                next.insert(key.clone(), value.clone());
            }
            1 => {
                next.remove(key);
            }
            2 | 3 if kind != Kind::List => {
                return Err((
                    ErrorCode::InvalidConfig,
                    format!("{key} is not a list config."),
                ));
            }
            2 => {
                let mut items = list(next.get(key));
                for item in list(value.as_ref()) {
                    if !items.contains(&item) {
                        items.push(item);
                    }
                }
                next.insert(key.clone(), items.join(","));
            }
            3 => {
                let remove = list(value.as_ref());
                let items: Vec<String> = list(next.get(key))
                    .into_iter()
                    .filter(|i| !remove.contains(i))
                    .collect();
                next.insert(key.clone(), items.join(","));
            }
            other => {
                return Err((
                    ErrorCode::InvalidRequest,
                    format!("Unknown config operation {other}."),
                ));
            }
        }
    }
    if validate_only {
        return Ok(());
    }
    match resource_type {
        TOPIC => {
            if let Some(topic) = state.topics.get_mut(name) {
                topic.configs = next;
            }
        }
        GROUP => {
            state.group_configs.insert(name.to_string(), next);
        }
        _ => {
            state.broker_configs.insert(name.to_string(), next);
        }
    }
    Ok(())
}

/// `ListConfigResources` v0–v1: the resources that hold configs. v0 lists
/// client-metrics subscriptions only, of which the fake has none.
pub(super) fn list_config_resources(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let types = if cx.version >= 1 {
        r.array(|r| r.i8())?
    } else {
        vec![CLIENT_METRICS]
    };
    r.tags()?;

    let supported = [TOPIC, BROKER, BROKER_LOGGER, CLIENT_METRICS, GROUP];
    let wanted: Vec<i8> = if types.is_empty() {
        supported.to_vec()
    } else {
        types
    };
    let (code, listed) = match cx.forced {
        Some(code) => (code, Vec::new()),
        None if wanted.iter().any(|t| !supported.contains(t)) => {
            (ErrorCode::UnsupportedVersion, Vec::new())
        }
        None => {
            let mut listed: Vec<(String, i8)> = Vec::new();
            for t in &wanted {
                match *t {
                    TOPIC => {
                        let mut names: Vec<&String> = cx.state.topics.keys().collect();
                        names.sort();
                        listed.extend(names.into_iter().map(|n| (n.clone(), TOPIC)));
                    }
                    BROKER | BROKER_LOGGER => {
                        listed.extend(cx.state.brokers.iter().map(|b| (b.node_id.to_string(), *t)))
                    }
                    GROUP => {
                        let mut names: BTreeSet<&String> = cx.state.groups.keys().collect();
                        names.extend(cx.state.share_groups.keys());
                        names.extend(cx.state.streams_groups.keys());
                        names.extend(cx.state.group_configs.keys());
                        listed.extend(names.into_iter().map(|n| (n.clone(), GROUP)));
                    }
                    _ => {}
                }
            }
            (ErrorCode::None, listed)
        }
    };

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(code);
    w.len(listed.len())?;
    for (name, resource_type) in &listed {
        w.string(name)?;
        if cx.version >= 1 {
            w.i8(*resource_type);
        }
        w.tags()?;
    }
    w.tags()
}

// ---------------------------------------------------------------------------
// ACLs
// ---------------------------------------------------------------------------

const ANY: i8 = 1;
const MATCH: i8 = 2;
const LITERAL: i8 = 3;
const PREFIXED: i8 = 4;
const CLUSTER_RESOURCE: i8 = 4;
const WILDCARD: &str = "*";

/// An ACL binding filter, as `DescribeAcls` and `DeleteAcls` send it.
struct AclFilter {
    resource_type: i8,
    resource_name: Option<String>,
    pattern_type: i8,
    principal: Option<String>,
    host: Option<String>,
    operation: i8,
    permission_type: i8,
}

impl AclFilter {
    fn read(r: &mut crate::testing::wire::FlexReader<'_>) -> Result<Self> {
        Ok(Self {
            resource_type: r.i8()?,
            resource_name: r.nullable_string()?,
            pattern_type: r.i8()?,
            principal: r.nullable_string()?,
            host: r.nullable_string()?,
            operation: r.i8()?,
            permission_type: r.i8()?,
        })
    }

    /// A filter naming an `UNKNOWN` value matches nothing and is refused.
    fn valid(&self) -> bool {
        self.resource_type > 0
            && self.pattern_type > 0
            && self.operation > 0
            && self.permission_type > 0
    }

    fn matches(&self, acl: &AclEntry) -> bool {
        let resource = (self.resource_type == ANY || self.resource_type == acl.resource_type)
            && match self.pattern_type {
                ANY => self
                    .resource_name
                    .as_ref()
                    .is_none_or(|n| *n == acl.resource_name),
                MATCH => self
                    .resource_name
                    .as_ref()
                    .is_none_or(|n| match acl.pattern_type {
                        LITERAL => *n == acl.resource_name || acl.resource_name == WILDCARD,
                        PREFIXED => n.starts_with(&acl.resource_name),
                        _ => false,
                    }),
                p => {
                    p == acl.pattern_type
                        && self
                            .resource_name
                            .as_ref()
                            .is_none_or(|n| *n == acl.resource_name)
                }
            };
        resource
            && self.principal.as_ref().is_none_or(|p| *p == acl.principal)
            && self.host.as_ref().is_none_or(|h| *h == acl.host)
            && (self.operation == ANY || self.operation == acl.operation)
            && (self.permission_type == ANY || self.permission_type == acl.permission_type)
    }
}

/// Why a new ACL binding is refused, as Kafka's controller words it.
fn acl_refusal(acl: &AclEntry) -> Option<String> {
    if !(2..=7).contains(&acl.resource_type) {
        Some(format!("Invalid resource type {}.", acl.resource_type))
    } else if acl.pattern_type != LITERAL && acl.pattern_type != PREFIXED {
        Some(format!("Invalid pattern type {}.", acl.pattern_type))
    } else if acl.operation <= ANY || acl.operation > 15 {
        Some(format!("Invalid operation {}.", acl.operation))
    } else if acl.permission_type != 2 && acl.permission_type != 3 {
        Some(format!("Invalid permission type {}.", acl.permission_type))
    } else if acl.resource_name.is_empty() {
        Some("Resource name must not be empty.".into())
    } else if acl.resource_type == CLUSTER_RESOURCE && acl.resource_name != "kafka-cluster" {
        Some("The only valid name for the CLUSTER resource is kafka-cluster.".into())
    } else if !acl
        .principal
        .split_once(':')
        .is_some_and(|(t, n)| !t.is_empty() && !n.is_empty())
    {
        Some(format!("Could not parse principal {}.", acl.principal))
    } else {
        None
    }
}

/// `DescribeAcls` v1–v3: stored ACL bindings matching a filter. Bindings are
/// stored, not enforced.
pub(super) fn describe_acls(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let filter = AclFilter::read(&mut r)?;
    r.tags()?;

    let (code, message, matched) = match cx.forced {
        Some(code) => (code, None, Vec::new()),
        None if !filter.valid() => (
            ErrorCode::InvalidRequest,
            Some("Filter has an UNKNOWN value."),
            Vec::new(),
        ),
        None => (
            ErrorCode::None,
            None,
            cx.state
                .acls
                .iter()
                .filter(|a| filter.matches(a))
                .cloned()
                .collect(),
        ),
    };
    let mut resources: BTreeMap<(i8, String, i8), Vec<&AclEntry>> = BTreeMap::new();
    for acl in &matched {
        resources
            .entry((
                acl.resource_type,
                acl.resource_name.clone(),
                acl.pattern_type,
            ))
            .or_default()
            .push(acl);
    }

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(code);
    w.nullable_string(message)?;
    w.len(resources.len())?;
    for ((resource_type, name, pattern_type), acls) in &resources {
        w.i8(*resource_type);
        w.string(name)?;
        w.i8(*pattern_type);
        w.len(acls.len())?;
        for acl in acls {
            w.string(&acl.principal)?;
            w.string(&acl.host)?;
            w.i8(acl.operation);
            w.i8(acl.permission_type);
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `CreateAcls` v1–v3, on the controller: store ACL bindings. A binding
/// already stored is not stored twice.
pub(super) fn create_acls(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let creations = r.array(|r| {
        let acl = AclEntry {
            resource_type: r.i8()?,
            resource_name: r.string()?,
            pattern_type: r.i8()?,
            principal: r.string()?,
            host: r.string()?,
            operation: r.i8()?,
            permission_type: r.i8()?,
        };
        r.tags()?;
        Ok(acl)
    })?;
    r.tags()?;

    let controller = cx.controller_error();
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(creations.len())?;
    for acl in creations {
        let (code, message) = match (controller, acl_refusal(&acl)) {
            (Some(code), _) => (code, None),
            (None, Some(message)) => (ErrorCode::InvalidRequest, Some(message)),
            (None, None) => {
                if !cx.state.acls.contains(&acl) {
                    cx.state.acls.push(acl);
                }
                (ErrorCode::None, None)
            }
        };
        w.error(code);
        w.nullable_string(message.as_deref())?;
        w.tags()?;
    }
    w.tags()
}

/// `DeleteAcls` v1–v3, on the controller: remove the bindings each filter
/// matches and report them.
pub(super) fn delete_acls(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let filters = r.array(|r| {
        let filter = AclFilter::read(r)?;
        r.tags()?;
        Ok(filter)
    })?;
    r.tags()?;

    let controller = cx.controller_error();
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(filters.len())?;
    for filter in &filters {
        let (code, removed) = match controller {
            Some(code) => (code, Vec::new()),
            None if !filter.valid() => (ErrorCode::InvalidRequest, Vec::new()),
            None => {
                let (removed, kept) = std::mem::take(&mut cx.state.acls)
                    .into_iter()
                    .partition(|a| filter.matches(a));
                cx.state.acls = kept;
                (ErrorCode::None, removed)
            }
        };
        w.error(code);
        w.nullable_string(None)?;
        w.len(removed.len())?;
        for acl in &removed {
            w.error(ErrorCode::None);
            w.nullable_string(None)?;
            w.i8(acl.resource_type);
            w.string(&acl.resource_name)?;
            w.i8(acl.pattern_type);
            w.string(&acl.principal)?;
            w.string(&acl.host)?;
            w.i8(acl.operation);
            w.i8(acl.permission_type);
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

// ---------------------------------------------------------------------------
// Client quotas
// ---------------------------------------------------------------------------

const QUOTA_ENTITY_TYPES: &[&str] = &["client-id", "ip", "user"];

fn quota_key_ok(entity: &QuotaEntity, key: &str) -> bool {
    if entity.iter().any(|(t, _)| t == "ip") {
        key == "connection_creation_rate"
    } else {
        matches!(
            key,
            "producer_byte_rate"
                | "consumer_byte_rate"
                | "request_percentage"
                | "controller_mutation_rate"
        )
    }
}

/// `DescribeClientQuotas` v0–v1: stored quotas whose entity matches every
/// component (`EXACT`, `DEFAULT` or `SPECIFIED`); `strict` excludes
/// entities with other entity types.
pub(super) fn describe_client_quotas(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let components = r.array(|r| {
        let entity_type = r.string()?;
        let match_type = r.i8()?;
        let value = r.nullable_string()?;
        r.tags()?;
        Ok((entity_type, match_type, value))
    })?;
    let strict = r.bool()?;
    r.tags()?;

    let types: BTreeSet<&str> = components.iter().map(|c| c.0.as_str()).collect();
    let refusal = if types.len() != components.len() {
        Some("Duplicate entity type in the filter.")
    } else if components
        .iter()
        .any(|(_, m, v)| !(0..=2).contains(m) || (*m == 0) != v.is_some())
    {
        Some("Invalid match type or match value.")
    } else {
        None
    };
    let (code, message, entries) = match (cx.forced, refusal) {
        (Some(code), _) => (code, None, None),
        (None, Some(message)) => (ErrorCode::InvalidRequest, Some(message), None),
        (None, None) => {
            let entries: Vec<(&QuotaEntity, &BTreeMap<String, f64>)> = cx
                .state
                .client_quotas
                .iter()
                .filter(|(entity, _)| {
                    components.iter().all(|(t, m, v)| {
                        entity
                            .iter()
                            .find(|(et, _)| et == t)
                            .is_some_and(|(_, name)| match m {
                                0 => name == v,
                                1 => name.is_none(),
                                _ => name.is_some(),
                            })
                    }) && (!strict || entity.len() == components.len())
                })
                .collect();
            (ErrorCode::None, None, Some(entries))
        }
    };

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(code);
    w.nullable_string(message)?;
    w.nullable_len(entries.as_ref().map(Vec::len))?;
    for (entity, values) in entries.iter().flatten() {
        w.len(entity.len())?;
        for (entity_type, name) in entity.iter() {
            w.string(entity_type)?;
            w.nullable_string(name.as_deref())?;
            w.tags()?;
        }
        w.len(values.len())?;
        for (key, value) in values.iter() {
            w.string(key)?;
            w.f64(*value);
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `AlterClientQuotas` v0–v1, on the controller: set and remove quota
/// values per entity.
pub(super) fn alter_client_quotas(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let entries = r.array(|r| {
        let entity = r.array(|r| {
            let entity_type = r.string()?;
            let name = r.nullable_string()?;
            r.tags()?;
            Ok((entity_type, name))
        })?;
        let ops = r.array(|r| {
            let key = r.string()?;
            let value = r.f64()?;
            let remove = r.bool()?;
            r.tags()?;
            Ok((key, value, remove))
        })?;
        r.tags()?;
        Ok((entity, ops))
    })?;
    let validate_only = r.bool()?;
    r.tags()?;

    let controller = cx.controller_error();
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(entries.len())?;
    for (entity, ops) in &entries {
        let mut key: QuotaEntity = entity.clone();
        key.sort();
        let types: BTreeSet<&str> = key.iter().map(|(t, _)| t.as_str()).collect();
        let refusal = if key.is_empty()
            || types.len() != key.len()
            || key
                .iter()
                .any(|(t, _)| !QUOTA_ENTITY_TYPES.contains(&t.as_str()))
            || (types.contains("ip") && key.len() > 1)
        {
            Some("Invalid quota entity.".to_string())
        } else {
            ops.iter()
                .find(|(k, v, remove)| {
                    !quota_key_ok(&key, k) || (!remove && !(v.is_finite() && *v > 0.0))
                })
                .map(|(k, v, _)| format!("Invalid quota {k}={v}."))
        };
        let (code, message) = match (controller, refusal) {
            (Some(code), _) => (code, None),
            (None, Some(message)) => (ErrorCode::InvalidRequest, Some(message)),
            (None, None) => {
                if !validate_only {
                    let values = cx.state.client_quotas.entry(key.clone()).or_default();
                    for (k, v, remove) in ops {
                        if *remove {
                            values.remove(k);
                        } else {
                            values.insert(k.clone(), *v);
                        }
                    }
                    if values.is_empty() {
                        cx.state.client_quotas.remove(&key);
                    }
                }
                (ErrorCode::None, None)
            }
        };
        w.error(code);
        w.nullable_string(message.as_deref())?;
        w.len(entity.len())?;
        for (entity_type, name) in entity {
            w.string(entity_type)?;
            w.nullable_string(name.as_deref())?;
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

// ---------------------------------------------------------------------------
// SCRAM credentials
// ---------------------------------------------------------------------------

const MIN_ITERATIONS: i32 = 4096;
const MAX_ITERATIONS: i32 = 16384;

/// `DescribeUserScramCredentials` v0: the mechanisms and iteration counts
/// of each user's credentials. Nothing else about a credential is kept.
pub(super) fn describe_user_scram_credentials(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let users = r.nullable_array(|r| {
        let name = r.string()?;
        r.tags()?;
        Ok(name)
    })?;
    r.tags()?;

    let requested: Vec<String> = match &users {
        Some(users) => users.clone(),
        None if cx.forced.is_none() => cx.state.scram_credential_infos.keys().cloned().collect(),
        None => Vec::new(),
    };
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(cx.forced.unwrap_or(ErrorCode::None));
    w.nullable_string(None)?;
    w.len(requested.len())?;
    for user in &requested {
        let duplicate = requested.iter().filter(|u| *u == user).count() > 1;
        let infos = cx.state.scram_credential_infos.get(user);
        let (code, message) = match (cx.forced, duplicate, infos) {
            (Some(code), _, _) => (code, None),
            (None, true, _) => (
                ErrorCode::DuplicateResource,
                Some(format!(
                    "Cannot describe SCRAM credentials for the same user twice in a single request: {user}"
                )),
            ),
            (None, false, None) => (
                ErrorCode::ResourceNotFound,
                Some(format!(
                    "Attempt to describe a user credential that does not exist: {user}"
                )),
            ),
            (None, false, Some(_)) => (ErrorCode::None, None),
        };
        w.string(user)?;
        w.error(code);
        w.nullable_string(message.as_deref())?;
        let infos: Vec<(i8, i32)> = match code {
            ErrorCode::None => infos
                .map(|m| m.iter().map(|(k, v)| (*k, *v)).collect())
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        w.len(infos.len())?;
        for (mechanism, iterations) in infos {
            w.i8(mechanism);
            w.i32(iterations);
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `AlterUserScramCredentials` v0, on the controller: add and remove
/// credentials. Only the mechanism and iteration count are kept; the salt
/// and salted password are read and dropped.
pub(super) fn alter_user_scram_credentials(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let deletions = r.array(|r| {
        let name = r.string()?;
        let mechanism = r.i8()?;
        r.tags()?;
        Ok((name, mechanism))
    })?;
    let upsertions = r.array(|r| {
        let name = r.string()?;
        let mechanism = r.i8()?;
        let iterations = r.i32()?;
        let salt_empty = r.bytes()?.is_empty();
        let salted_password_empty = r.bytes()?.is_empty();
        r.tags()?;
        Ok((
            name,
            mechanism,
            iterations,
            salt_empty || salted_password_empty,
        ))
    })?;
    r.tags()?;

    // One result per user, in the order users first appear.
    let mut users: Vec<String> = Vec::new();
    for name in deletions
        .iter()
        .map(|d| &d.0)
        .chain(upsertions.iter().map(|u| &u.0))
    {
        if !users.contains(name) {
            users.push(name.clone());
        }
    }
    let controller = cx.controller_error();
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(users.len())?;
    for user in &users {
        let dels: Vec<i8> = deletions
            .iter()
            .filter(|d| d.0 == *user)
            .map(|d| d.1)
            .collect();
        let ups: Vec<&(String, i8, i32, bool)> =
            upsertions.iter().filter(|u| u.0 == *user).collect();
        let mechanisms: Vec<i8> = dels
            .iter()
            .copied()
            .chain(ups.iter().map(|u| u.1))
            .collect();
        let distinct: BTreeSet<i8> = mechanisms.iter().copied().collect();
        let existing = cx.state.scram_credential_infos.get(user);
        let refusal = if user.is_empty() {
            Some((
                ErrorCode::UnacceptableCredential,
                "Username must not be empty".to_string(),
            ))
        } else if distinct.len() != mechanisms.len() {
            Some((
                ErrorCode::DuplicateResource,
                "A user credential cannot be altered twice in the same request".to_string(),
            ))
        } else if mechanisms.iter().any(|m| !(1..=2).contains(m)) {
            Some((
                ErrorCode::UnsupportedSaslMechanism,
                "Unknown SCRAM mechanism".to_string(),
            ))
        } else if dels
            .iter()
            .any(|m| existing.is_none_or(|e| !e.contains_key(m)))
        {
            Some((
                ErrorCode::ResourceNotFound,
                "Attempt to delete a user credential that does not exist".to_string(),
            ))
        } else if ups.iter().any(|u| u.3) {
            Some((
                ErrorCode::UnacceptableCredential,
                "Credential salt and salted password must not be empty".to_string(),
            ))
        } else if ups.iter().any(|u| u.2 < MIN_ITERATIONS) {
            Some((
                ErrorCode::UnacceptableCredential,
                format!("Too few iterations; the minimum is {MIN_ITERATIONS}"),
            ))
        } else if ups.iter().any(|u| u.2 > MAX_ITERATIONS) {
            Some((
                ErrorCode::UnacceptableCredential,
                format!("Too many iterations; the maximum is {MAX_ITERATIONS}"),
            ))
        } else {
            None
        };
        let (code, message) = match (controller, refusal) {
            (Some(code), _) => (code, None),
            (None, Some((code, message))) => (code, Some(message)),
            (None, None) => {
                let infos = cx
                    .state
                    .scram_credential_infos
                    .entry(user.clone())
                    .or_default();
                for m in &dels {
                    infos.remove(m);
                }
                for u in &ups {
                    infos.insert(u.1, u.2);
                }
                if infos.is_empty() {
                    cx.state.scram_credential_infos.remove(user);
                }
                (ErrorCode::None, None)
            }
        };
        w.string(user)?;
        w.error(code);
        w.nullable_string(message.as_deref())?;
        w.tags()?;
    }
    w.tags()
}

// ---------------------------------------------------------------------------
// Delegation tokens
// ---------------------------------------------------------------------------

/// Kafka's `delegation.token.max.lifetime.ms` default: seven days.
const TOKEN_MAX_LIFETIME_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// Kafka's `delegation.token.expiry.time.ms` default: one day.
const TOKEN_RENEW_INTERVAL_MS: i64 = 24 * 60 * 60 * 1000;

/// The authenticated principal, or `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED`:
/// Kafka issues and manages tokens only over SASL connections.
fn token_requester(cx: &Cx<'_>) -> std::result::Result<String, ErrorCode> {
    if let Some(code) = cx.forced {
        return Err(code);
    }
    cx.state
        .sasl_plain
        .as_ref()
        .map(|(user, _)| format!("User:{user}"))
        .ok_or(ErrorCode::DelegationTokenRequestNotAllowed)
}

/// Drop tokens past their expiry, as Kafka's expiry task does.
fn expire_tokens(state: &mut ClusterState) {
    let now = state.now_ms();
    state
        .delegation_tokens
        .retain(|t| t.expiry_timestamp_ms >= now);
}

fn split_principal(principal: &str) -> (&str, &str) {
    principal.split_once(':').unwrap_or(("", principal))
}

/// `CreateDelegationToken` v1–v3, on the controller, over SASL only.
pub(super) fn create_delegation_token(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let (owner_type, owner_name) = if cx.version >= 3 {
        (r.nullable_string()?, r.nullable_string()?)
    } else {
        (None, None)
    };
    let renewers = r.array(|r| {
        let principal_type = r.string()?;
        let name = r.string()?;
        r.tags()?;
        Ok((principal_type, name))
    })?;
    let max_lifetime_ms = r.i64()?;
    r.tags()?;

    let issued = token_requester(cx)
        .and_then(|requester| cx.controller_error().map_or(Ok(requester), Err))
        .and_then(|requester| {
            let owner = match (owner_type, owner_name) {
                (Some(t), Some(n)) => format!("{t}:{n}"),
                _ => requester.clone(),
            };
            if split_principal(&owner).0 != "User" || renewers.iter().any(|(t, _)| t != "User") {
                return Err(ErrorCode::InvalidPrincipalType);
            }
            expire_tokens(cx.state);
            let now = cx.state.now_ms();
            let lifetime = if max_lifetime_ms > 0 {
                max_lifetime_ms.min(TOKEN_MAX_LIFETIME_MS)
            } else {
                TOKEN_MAX_LIFETIME_MS
            };
            let (token_id, hmac) = cx.state.next_token();
            let token = FakeDelegationToken {
                token_id,
                hmac,
                owner,
                requester,
                renewers: renewers.iter().map(|(t, n)| format!("{t}:{n}")).collect(),
                issue_timestamp_ms: now,
                expiry_timestamp_ms: now + TOKEN_RENEW_INTERVAL_MS.min(lifetime),
                max_timestamp_ms: now + lifetime,
            };
            cx.state.delegation_tokens.push(token.clone());
            Ok(token)
        });

    let mut w = cx.writer(out);
    match &issued {
        Ok(token) => {
            let (owner_type, owner_name) = split_principal(&token.owner);
            let (requester_type, requester_name) = split_principal(&token.requester);
            w.error(ErrorCode::None);
            w.string(owner_type)?;
            w.string(owner_name)?;
            if cx.version >= 3 {
                w.string(requester_type)?;
                w.string(requester_name)?;
            }
            w.i64(token.issue_timestamp_ms);
            w.i64(token.expiry_timestamp_ms);
            w.i64(token.max_timestamp_ms);
            w.string(&token.token_id)?;
            w.bytes(&token.hmac)?;
        }
        Err(code) => {
            w.error(*code);
            w.string("")?;
            w.string("")?;
            if cx.version >= 3 {
                w.string("")?;
                w.string("")?;
            }
            w.i64(-1);
            w.i64(-1);
            w.i64(-1);
            w.string("")?;
            w.bytes(&Bytes::new())?;
        }
    }
    w.i32(0); // throttle_time_ms
    w.tags()
}

/// `RenewDelegationToken` and `ExpireDelegationToken` v1–v2: move a
/// token's expiry, by its owner or a renewer. A negative expiry period
/// expires the token at once.
pub(super) fn renew_or_expire_delegation_token(
    api_key: ApiKey,
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let hmac = r.bytes()?;
    let period_ms = r.i64()?;
    r.tags()?;

    let renew = api_key == ApiKey::RenewDelegationToken;
    let result = token_requester(cx).and_then(|requester| {
        let now = cx.state.now_ms();
        let index = cx
            .state
            .delegation_tokens
            .iter()
            .position(|t| t.hmac == hmac)
            .ok_or(ErrorCode::DelegationTokenNotFound)?;
        let Some(token) = cx.state.delegation_tokens.get_mut(index) else {
            return Err(ErrorCode::DelegationTokenNotFound);
        };
        if token.owner != requester && !token.renewers.contains(&requester) {
            return Err(ErrorCode::DelegationTokenOwnerMismatch);
        }
        if token.expiry_timestamp_ms < now {
            cx.state.delegation_tokens.remove(index);
            return Err(ErrorCode::DelegationTokenExpired);
        }
        if !renew && period_ms < 0 {
            cx.state.delegation_tokens.remove(index);
            return Ok(now);
        }
        let period = if renew && period_ms < 0 {
            TOKEN_RENEW_INTERVAL_MS
        } else {
            period_ms
        };
        token.expiry_timestamp_ms = now.saturating_add(period).min(token.max_timestamp_ms);
        Ok(token.expiry_timestamp_ms)
    });

    let mut w = cx.writer(out);
    w.error(result.err().unwrap_or(ErrorCode::None));
    w.i64(result.unwrap_or(-1));
    w.i32(0); // throttle_time_ms
    w.tags()
}

/// `DescribeDelegationToken` v1–v3: live tokens, optionally only those of
/// the named owners.
pub(super) fn describe_delegation_token(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let owners = r.nullable_array(|r| {
        let principal_type = r.string()?;
        let name = r.string()?;
        r.tags()?;
        Ok(format!("{principal_type}:{name}"))
    })?;
    r.tags()?;

    let result = token_requester(cx).map(|_| {
        expire_tokens(cx.state);
        cx.state
            .delegation_tokens
            .iter()
            .filter(|t| owners.as_ref().is_none_or(|o| o.contains(&t.owner)))
            .cloned()
            .collect::<Vec<_>>()
    });

    let mut w = cx.writer(out);
    w.error(result.as_ref().err().copied().unwrap_or(ErrorCode::None));
    let tokens = result.unwrap_or_default();
    w.len(tokens.len())?;
    for token in &tokens {
        let (owner_type, owner_name) = split_principal(&token.owner);
        w.string(owner_type)?;
        w.string(owner_name)?;
        if cx.version >= 3 {
            let (requester_type, requester_name) = split_principal(&token.requester);
            w.string(requester_type)?;
            w.string(requester_name)?;
        }
        w.i64(token.issue_timestamp_ms);
        w.i64(token.expiry_timestamp_ms);
        w.i64(token.max_timestamp_ms);
        w.string(&token.token_id)?;
        w.bytes(&token.hmac)?;
        w.len(token.renewers.len())?;
        for renewer in &token.renewers {
            let (t, n) = split_principal(renewer);
            w.string(t)?;
            w.string(n)?;
            w.tags()?;
        }
        w.tags()?;
    }
    w.i32(0); // throttle_time_ms
    w.tags()
}

// ---------------------------------------------------------------------------
// Metadata quorum
// ---------------------------------------------------------------------------

const METADATA_TOPIC: &str = "__cluster_metadata";

/// The KRaft voters: the configured ones, or the active controller alone.
fn voters(state: &ClusterState) -> Vec<(i32, [u8; 16])> {
    if state.raft_voters.is_empty() {
        vec![(state.controller_id, [0; 16])]
    } else {
        state
            .raft_voters
            .iter()
            .map(|(id, dir)| (*id, *dir))
            .collect()
    }
}

/// `DescribeQuorum` v0–v2: the `__cluster_metadata` partition's leader,
/// voters and observers, every replica caught up.
pub(super) fn describe_quorum(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let topics = r.array(|r| {
        let name = r.string()?;
        let partitions = r.array(|r| {
            let index = r.i32()?;
            r.tags()?;
            Ok(index)
        })?;
        r.tags()?;
        Ok((name, partitions))
    })?;
    r.tags()?;

    let voters = voters(cx.state);
    let observers: Vec<i32> = cx
        .state
        .brokers
        .iter()
        .map(|b| b.node_id)
        .filter(|id| !voters.iter().any(|v| v.0 == *id))
        .collect();
    let now = cx.state.now_ms();
    let high_watermark = cx.state.finalized_features_epoch.max(0);

    let mut w = cx.writer(out);
    w.error(cx.forced.unwrap_or(ErrorCode::None));
    if cx.version >= 2 {
        w.nullable_string(None)?;
    }
    w.len(topics.len())?;
    for (name, partitions) in &topics {
        w.string(name)?;
        w.len(partitions.len())?;
        for &partition in partitions {
            let code = cx
                .forced
                .unwrap_or(if name == METADATA_TOPIC && partition == 0 {
                    ErrorCode::None
                } else {
                    ErrorCode::UnknownTopicOrPartition
                });
            let served = code == ErrorCode::None;
            w.i32(partition);
            w.error(code);
            if cx.version >= 2 {
                w.nullable_string(None)?;
            }
            w.i32(if served { cx.state.controller_id } else { -1 });
            w.i32(if served { 1 } else { -1 });
            w.i64(if served { high_watermark } else { -1 });
            let replicas: [Vec<(i32, [u8; 16])>; 2] = if served {
                [
                    voters.clone(),
                    observers.iter().map(|id| (*id, [0; 16])).collect(),
                ]
            } else {
                [Vec::new(), Vec::new()]
            };
            for set in &replicas {
                w.len(set.len())?;
                for (id, dir) in set {
                    w.i32(*id);
                    if cx.version >= 2 {
                        w.uuid(dir);
                    }
                    w.i64(high_watermark);
                    if cx.version >= 1 {
                        w.i64(now);
                        w.i64(now);
                    }
                    w.tags()?;
                }
            }
            w.tags()?;
        }
        w.tags()?;
    }
    if cx.version >= 2 {
        let nodes: Vec<_> = voters
            .iter()
            .filter_map(|(id, _)| cx.state.brokers.iter().find(|b| b.node_id == *id))
            .collect();
        w.len(nodes.len())?;
        for node in nodes {
            w.i32(node.node_id);
            w.len(1)?;
            w.string("CONTROLLER")?;
            w.string(&node.host)?;
            w.u16(u16::try_from(node.port).unwrap_or(0));
            w.tags()?;
            w.tags()?;
        }
    }
    w.tags()
}

/// `UnregisterController` v0: forget a controller that is no longer a
/// voter.
pub(super) fn unregister_controller(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let controller_id = r.i32()?;
    r.tags()?;

    let (code, message) = match cx.forced {
        Some(code) => (code, None),
        None if voters(cx.state).iter().any(|v| v.0 == controller_id) => (
            ErrorCode::InvalidRequest,
            Some(format!("Controller {controller_id} is still a voter.")),
        ),
        None if !cx.state.controller_registrations.remove(&controller_id) => (
            ErrorCode::BrokerIdNotRegistered,
            Some(format!("Controller {controller_id} is not registered.")),
        ),
        None => (ErrorCode::None, None),
    };
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(code);
    w.nullable_string(message.as_deref())
        .and_then(|()| w.tags())
}
