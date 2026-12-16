//! Group and transaction administration: listing and deleting groups,
//! deleting committed offsets, describing KIP-848 groups, describing and
//! listing transactions, and share-group offsets.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Bytes, BytesMut};

use super::Cx;
use crate::error::{ErrorCode, Result};
use crate::testing::state::{ClusterState, GroupState, TxnStatus};

/// `GroupType` names, as `ListGroups` v5 filters and reports them.
const CLASSIC: &str = "classic";
const CONSUMER: &str = "consumer";
const SHARE: &str = "share";
const STREAMS: &str = "streams";

/// Transaction states Kafka knows, for `ListTransactions` state filters.
const TRANSACTION_STATES: &[&str] = &[
    "Empty",
    "Ongoing",
    "PrepareCommit",
    "PrepareAbort",
    "CompleteCommit",
    "CompleteAbort",
    "Dead",
    "PrepareEpochFence",
];

/// One group as `ListGroups` reports it.
struct Listing {
    group_id: String,
    protocol_type: String,
    state: String,
    group_type: &'static str,
}

/// Whether a group in [`ClusterState::groups`] is a KIP-848 consumer group
/// rather than a classic one.
fn is_consumer_group(group: &GroupState) -> bool {
    !group.consumer_members.is_empty() || group.group_epoch > 0
}

/// A KIP-848 group's state: `Reconciling` while a member has not caught up
/// with its assignment.
fn consumer_group_state(group: &GroupState) -> &'static str {
    if group.consumer_members.is_empty() {
        "Empty"
    } else if group
        .consumer_members
        .values()
        .any(|m| m.owned != m.assignment)
    {
        "Reconciling"
    } else {
        "Stable"
    }
}

fn listings(state: &ClusterState, node_id: i32) -> Vec<Listing> {
    let mut out = Vec::new();
    for (id, group) in &state.groups {
        if state.group_coordinator(id) != node_id {
            continue;
        }
        out.push(if is_consumer_group(group) {
            Listing {
                group_id: id.clone(),
                protocol_type: CONSUMER.to_string(),
                state: consumer_group_state(group).to_string(),
                group_type: CONSUMER,
            }
        } else {
            Listing {
                group_id: id.clone(),
                protocol_type: group.protocol_type.clone(),
                state: group.state.as_str().to_string(),
                group_type: CLASSIC,
            }
        });
    }
    for (id, group) in &state.share_groups {
        if state.group_coordinator(id) == node_id {
            out.push(Listing {
                group_id: id.clone(),
                protocol_type: SHARE.to_string(),
                state: if group.members.is_empty() {
                    "Empty"
                } else {
                    "Stable"
                }
                .to_string(),
                group_type: SHARE,
            });
        }
    }
    for (id, group) in &state.streams_groups {
        if state.group_coordinator(id) == node_id {
            out.push(Listing {
                group_id: id.clone(),
                protocol_type: STREAMS.to_string(),
                state: group.group_state.clone(),
                group_type: STREAMS,
            });
        }
    }
    out.sort_by(|a, b| a.group_id.cmp(&b.group_id));
    out
}

/// `ListGroups` v1–v5: the groups this broker coordinates, filtered by state
/// (v4) and type (v5), both case-insensitively.
pub(super) fn list_groups(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let states = if cx.version >= 4 {
        r.string_array()?
    } else {
        Vec::new()
    };
    let types = if cx.version >= 5 {
        r.string_array()?
    } else {
        Vec::new()
    };
    r.tags()?;

    let groups: Vec<Listing> = match cx.forced {
        Some(_) => Vec::new(),
        None => listings(cx.state, cx.node_id)
            .into_iter()
            .filter(|g| {
                states.is_empty() || states.iter().any(|s| s.eq_ignore_ascii_case(&g.state))
            })
            .filter(|g| {
                types.is_empty() || types.iter().any(|t| t.eq_ignore_ascii_case(g.group_type))
            })
            .collect(),
    };

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(cx.forced.unwrap_or(ErrorCode::None));
    w.len(groups.len())?;
    for g in &groups {
        w.string(&g.group_id)?;
        w.string(&g.protocol_type)?;
        if cx.version >= 4 {
            w.string(&g.state)?;
        }
        if cx.version >= 5 {
            w.string(g.group_type)?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `DeleteGroups` v0–v3, on each group's coordinator: delete a group and its
/// committed offsets, refusing one with members.
pub(super) fn delete_groups(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let names = r.string_array()?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(names.len())?;
    for group_id in &names {
        if cx.scope.group.is_none() {
            cx.scope.group = Some(group_id.clone());
        }
        let code = cx
            .coordinator_error(group_id)
            .unwrap_or_else(|| delete_group(cx.state, group_id));
        w.string(group_id)?;
        w.error(code);
        if cx.version >= 3 {
            w.nullable_string(None)?;
        }
        w.tags()?;
    }
    w.tags()
}

fn delete_group(state: &mut ClusterState, group_id: &str) -> ErrorCode {
    let live = match (
        state.groups.get(group_id),
        state.share_groups.get(group_id),
        state.streams_groups.get(group_id),
    ) {
        (None, None, None) => return ErrorCode::GroupIdNotFound,
        (group, share, streams) => {
            group.is_some_and(|g| !g.members.is_empty() || !g.consumer_members.is_empty())
                || share.is_some_and(|g| !g.members.is_empty())
                || streams.is_some_and(|g| !g.members.is_empty())
        }
    };
    if live {
        return ErrorCode::NonEmptyGroup;
    }
    state.groups.remove(group_id);
    state.share_groups.remove(group_id);
    state.streams_groups.remove(group_id);
    ErrorCode::None
}

/// Topics a group's live members subscribe to.
fn subscribed_topics(group: &GroupState) -> BTreeSet<String> {
    let mut topics: BTreeSet<String> = group
        .consumer_members
        .values()
        .flat_map(|m| m.subscribed_topics.iter().cloned())
        .collect();
    for member in &group.members {
        if let Ok(subscription) =
            crate::protocol::decode_consumer_protocol_subscription(&member.metadata)
        {
            topics.extend(subscription.topics);
        }
    }
    topics
}

/// `OffsetDelete` v0, on the group's coordinator: delete committed offsets,
/// refusing a topic a live member subscribes to.
pub(super) fn offset_delete(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let group_id = r.string()?;
    let topics = r.array(|r| {
        let name = r.string()?;
        let partitions = r.array(|r| r.i32())?;
        Ok((name, partitions))
    })?;
    cx.scope.group = Some(group_id.clone());

    let top_level = cx.coordinator_error(&group_id).or_else(|| {
        (!cx.state.groups.contains_key(&group_id)).then_some(ErrorCode::GroupIdNotFound)
    });
    let subscribed = cx
        .state
        .groups
        .get(&group_id)
        .map(subscribed_topics)
        .unwrap_or_default();

    let mut w = cx.writer(out);
    w.error(top_level.unwrap_or(ErrorCode::None));
    w.i32(0); // throttle_time_ms
    let topics_out = match top_level {
        Some(_) if cx.forced.is_none() => &[][..],
        _ => &topics[..],
    };
    w.len(topics_out.len())?;
    for (name, partitions) in topics_out {
        cx.scope.partitions(name, partitions.iter().copied());
        w.string(name)?;
        w.len(partitions.len())?;
        for &partition in partitions {
            let code = top_level.unwrap_or_else(|| {
                if cx.state.partition(name, partition).is_none() {
                    ErrorCode::UnknownTopicOrPartition
                } else if subscribed.contains(name) {
                    ErrorCode::GroupSubscribedToTopic
                } else {
                    if let Some(group) = cx.state.groups.get_mut(&group_id) {
                        group.offsets.remove(&(name.clone(), partition));
                    }
                    ErrorCode::None
                }
            });
            w.i32(partition);
            w.error(code);
        }
    }
    Ok(())
}

/// `ConsumerGroupDescribe` v0–v1, on each group's coordinator: KIP-848
/// groups. A classic group, or none, is `GROUP_ID_NOT_FOUND`, as Kafka 4.x
/// answers.
pub(super) fn consumer_group_describe(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let group_ids = r.string_array()?;
    let include_operations = r.bool()?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(group_ids.len())?;
    for group_id in &group_ids {
        if cx.scope.group.is_none() {
            cx.scope.group = Some(group_id.clone());
        }
        let error = cx.coordinator_error(group_id);
        let group = cx
            .state
            .groups
            .get(group_id)
            .filter(|g| error.is_none() && is_consumer_group(g));
        let Some(group) = group else {
            let code = error.unwrap_or(ErrorCode::GroupIdNotFound);
            let message = (code == ErrorCode::GroupIdNotFound)
                .then(|| format!("Group {group_id} is not a consumer group."));
            w.error(code);
            w.nullable_string(message.as_deref())?;
            w.string(group_id)?;
            w.string("Dead")?;
            w.i32(-1); // group_epoch
            w.i32(-1); // assignment_epoch
            w.string("")?; // assignor_name
            w.len(0)?;
            w.i32(i32::MIN);
            w.tags()?;
            continue;
        };
        w.error(ErrorCode::None);
        w.nullable_string(None)?;
        w.string(group_id)?;
        w.string(consumer_group_state(group))?;
        w.i32(group.group_epoch);
        w.i32(group.group_epoch);
        w.string("uniform")?;
        let mut members: Vec<_> = group.consumer_members.iter().collect();
        members.sort_by(|a, b| a.0.cmp(b.0));
        w.len(members.len())?;
        for (member_id, m) in members {
            w.string(member_id)?;
            w.nullable_string(m.instance_id.as_deref())?;
            w.nullable_string(None)?; // rack_id
            w.i32(m.member_epoch);
            w.string(&m.client_id)?;
            w.string("/127.0.0.1")?;
            w.string_array(&m.subscribed_names)?;
            w.nullable_string(m.subscribed_regex.as_deref())?;
            for assignment in [&m.assignment, &m.assignment] {
                let mut topics: Vec<_> = assignment.iter().collect();
                topics.sort();
                w.len(topics.len())?;
                for (topic, partitions) in topics {
                    let id = cx.state.topics.get(topic).map_or([0; 16], |t| t.topic_id);
                    let mut partitions = partitions.clone();
                    partitions.sort_unstable();
                    w.uuid(&id);
                    w.string(topic)?;
                    w.i32_array(&partitions)?;
                    w.tags()?;
                }
                w.tags()?;
            }
            if cx.version >= 1 {
                w.i8(1); // member_type: consumer
            }
            w.tags()?;
        }
        // READ (3), DELETE (6) and DESCRIBE (8), as for a superuser.
        w.i32(if include_operations {
            1 << 3 | 1 << 6 | 1 << 8
        } else {
            i32::MIN
        });
        w.tags()?;
    }
    w.tags()
}

/// When a transaction started, on the cluster's clock, or `-1`.
fn start_time_ms(state: &ClusterState, started: Option<tokio::time::Instant>) -> i64 {
    started.map_or(-1, |at| {
        state.now_ms() - i64::try_from(at.elapsed().as_millis()).unwrap_or(0)
    })
}

/// `DescribeTransactions` v0, on each transactional ID's coordinator.
pub(super) fn describe_transactions(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let ids = r.string_array()?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(ids.len())?;
    for id in &ids {
        let error = cx.forced.or_else(|| {
            (cx.state.txn_coordinator(id) != cx.node_id).then_some(ErrorCode::NotCoordinator)
        });
        let txn = cx.state.transactions.get(id).filter(|_| error.is_none());
        let code = error.unwrap_or(if txn.is_some() {
            ErrorCode::None
        } else {
            ErrorCode::TransactionalIdNotFound
        });
        w.error(code);
        w.string(id)?;
        match txn {
            Some(txn) => {
                let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
                for (topic, partition) in &txn.partitions {
                    topics.entry(topic).or_default().push(*partition);
                }
                w.string(txn.status.as_str())?;
                w.i32(txn.transaction_timeout_ms);
                w.i64(start_time_ms(cx.state, txn.started));
                w.i64(txn.producer_id);
                w.i16(txn.producer_epoch);
                w.len(topics.len())?;
                for (topic, partitions) in topics {
                    w.string(topic)?;
                    w.i32_array(&partitions)?;
                    w.tags()?;
                }
            }
            None => {
                w.string("")?;
                w.i32(0);
                w.i64(-1);
                w.i64(-1);
                w.i16(-1);
                w.len(0)?;
            }
        }
        w.tags()?;
    }
    w.tags()
}

/// `ListTransactions` v0–v2: the transactions this broker coordinates,
/// filtered by state, producer ID, duration (v1) and ID pattern (v2).
pub(super) fn list_transactions(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let state_filters = r.string_array()?;
    let producer_filters = r.array(|r| r.i64())?;
    let duration_filter = if cx.version >= 1 { r.i64()? } else { -1 };
    let pattern = if cx.version >= 2 {
        r.nullable_string()?
    } else {
        None
    };
    r.tags()?;

    let unknown: Vec<String> = state_filters
        .iter()
        .filter(|s| !TRANSACTION_STATES.contains(&s.as_str()))
        .cloned()
        .collect();
    let matcher = match pattern.as_deref().filter(|p| !p.is_empty()) {
        None => Ok(None),
        Some(p) => regex_lite::Regex::new(&format!("^(?:{p})$")).map(Some),
    };
    let (code, listed) = match (cx.forced, matcher) {
        (Some(code), _) => (code, Vec::new()),
        (None, Err(_)) => (ErrorCode::InvalidRegularExpression, Vec::new()),
        (None, Ok(matcher)) => {
            let mut listed: Vec<(String, i64, TxnStatus)> = cx
                .state
                .transactions
                .iter()
                .filter(|(id, _)| cx.state.txn_coordinator(id) == cx.node_id)
                .filter(|(_, t)| {
                    state_filters.is_empty() || state_filters.iter().any(|s| s == t.status.as_str())
                })
                .filter(|(_, t)| {
                    producer_filters.is_empty() || producer_filters.contains(&t.producer_id)
                })
                .filter(|(_, t)| {
                    duration_filter < 0
                        || t.started.is_some_and(|at| {
                            i64::try_from(at.elapsed().as_millis()).unwrap_or(i64::MAX)
                                >= duration_filter
                        })
                })
                .filter(|(id, _)| matcher.as_ref().is_none_or(|m| m.is_match(id)))
                .map(|(id, t)| (id.clone(), t.producer_id, t.status))
                .collect();
            listed.sort_by(|a, b| a.0.cmp(&b.0));
            (ErrorCode::None, listed)
        }
    };

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(code);
    w.string_array(&unknown)?;
    w.len(listed.len())?;
    for (id, producer_id, status) in &listed {
        w.string(id)?;
        w.i64(*producer_id);
        w.string(status.as_str())?;
        w.tags()?;
    }
    w.tags()
}

/// `DescribeShareGroupOffsets` v0–v1, on each group's coordinator: the
/// share-partition start offsets, and (v1) the records not yet delivered
/// and acknowledged.
pub(super) fn describe_share_group_offsets(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let groups = r.array(|r| {
        let group_id = r.string()?;
        let topics = r.nullable_array(|r| {
            let name = r.string()?;
            let partitions = r.i32_array()?;
            r.tags()?;
            Ok((name, partitions))
        })?;
        r.tags()?;
        Ok((group_id, topics))
    })?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(groups.len())?;
    for (group_id, topics) in &groups {
        if cx.scope.group.is_none() {
            cx.scope.group = Some(group_id.clone());
        }
        for (name, partitions) in topics.iter().flatten() {
            cx.scope.partitions(name, partitions.iter().copied());
        }
        let error = cx.coordinator_error(group_id).or_else(|| {
            (!cx.state.share_groups.contains_key(group_id)).then_some(ErrorCode::GroupIdNotFound)
        });
        let wanted: Vec<(String, Vec<i32>)> = match (error, topics) {
            (Some(_), _) => Vec::new(),
            (None, Some(topics)) => topics.clone(),
            (None, None) => {
                let mut all: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                if let Some(group) = cx.state.share_groups.get(group_id) {
                    for (topic, partition) in group.partitions.keys() {
                        all.entry(topic.clone()).or_default().push(*partition);
                    }
                }
                all.into_iter()
                    .map(|(t, mut p)| {
                        p.sort_unstable();
                        (t, p)
                    })
                    .collect()
            }
        };
        w.string(group_id)?;
        w.len(wanted.len())?;
        for (name, partitions) in &wanted {
            let topic = cx.state.topics.get(name);
            w.string(name)?;
            w.uuid(&topic.map_or([0; 16], |t| t.topic_id));
            w.len(partitions.len())?;
            for &partition in partitions {
                let log = cx.state.partition(name, partition);
                let share = cx
                    .state
                    .share_groups
                    .get(group_id)
                    .and_then(|g| g.partitions.get(&(name.clone(), partition)));
                let (code, start, epoch, lag) = match (log, share) {
                    (None, _) => (ErrorCode::UnknownTopicOrPartition, -1, -1, -1),
                    (Some(_), None) => (ErrorCode::None, -1, -1, -1),
                    (Some(log), Some(share)) => {
                        let done = share.archived.len() as i64;
                        let lag = (log.next_offset - share.start_offset - done).max(0);
                        (ErrorCode::None, share.start_offset, log.leader_epoch, lag)
                    }
                };
                w.i32(partition);
                w.i64(start);
                w.i32(epoch);
                if cx.version >= 1 {
                    w.i64(lag);
                }
                w.error(code);
                w.nullable_string(None)?;
                w.tags()?;
            }
            w.tags()?;
        }
        w.error(error.unwrap_or(ErrorCode::None));
        w.nullable_string(None)?;
        w.tags()?;
    }
    w.tags()
}

/// `AlterShareGroupOffsets` v0, on the group's coordinator: reset
/// share-partition start offsets. The group must have no members.
pub(super) fn alter_share_group_offsets(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let group_id = r.string()?;
    let topics = r.array(|r| {
        let name = r.string()?;
        let partitions = r.array(|r| {
            let index = r.i32()?;
            let start_offset = r.i64()?;
            r.tags()?;
            Ok((index, start_offset))
        })?;
        r.tags()?;
        Ok((name, partitions))
    })?;
    r.tags()?;
    cx.scope.group = Some(group_id.clone());

    let top_level = cx.coordinator_error(&group_id).or_else(|| {
        cx.state
            .share_groups
            .get(&group_id)
            .is_some_and(|g| !g.members.is_empty())
            .then_some(ErrorCode::NonEmptyGroup)
    });

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(top_level.unwrap_or(ErrorCode::None));
    w.nullable_string(None)?;
    w.len(topics.len())?;
    for (name, partitions) in &topics {
        cx.scope.partitions(name, partitions.iter().map(|p| p.0));
        let topic_id = cx.state.topics.get(name).map_or([0; 16], |t| t.topic_id);
        w.string(name)?;
        w.uuid(&topic_id);
        w.len(partitions.len())?;
        for &(partition, start_offset) in partitions {
            let code = top_level.unwrap_or_else(|| {
                if cx.state.partition(name, partition).is_none() {
                    return ErrorCode::UnknownTopicOrPartition;
                }
                let group = cx.state.share_groups.entry(group_id.clone()).or_default();
                let share = group
                    .partitions
                    .entry((name.clone(), partition))
                    .or_default();
                *share = Default::default();
                share.start_offset = start_offset;
                ErrorCode::None
            });
            w.i32(partition);
            w.error(code);
            w.nullable_string(None)?;
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `DeleteShareGroupOffsets` v0, on the group's coordinator: forget a share
/// group's state for whole topics. The group must have no members.
pub(super) fn delete_share_group_offsets(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let group_id = r.string()?;
    let topics = r.array(|r| {
        let name = r.string()?;
        r.tags()?;
        Ok(name)
    })?;
    r.tags()?;
    cx.scope.group = Some(group_id.clone());

    let top_level =
        cx.coordinator_error(&group_id)
            .or_else(|| match cx.state.share_groups.get(&group_id) {
                None => Some(ErrorCode::GroupIdNotFound),
                Some(g) if !g.members.is_empty() => Some(ErrorCode::NonEmptyGroup),
                Some(_) => None,
            });

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(top_level.unwrap_or(ErrorCode::None));
    w.nullable_string(None)?;
    let topics_out = match top_level {
        Some(_) if cx.forced.is_none() => &[][..],
        _ => &topics[..],
    };
    w.len(topics_out.len())?;
    for name in topics_out {
        cx.scope.topic(name);
        let topic_id = cx.state.topics.get(name).map(|t| t.topic_id);
        let code = top_level.unwrap_or_else(|| match topic_id {
            None => ErrorCode::UnknownTopicOrPartition,
            Some(_) => {
                if let Some(group) = cx.state.share_groups.get_mut(&group_id) {
                    group.partitions.retain(|(topic, _), _| topic != name);
                }
                ErrorCode::None
            }
        });
        w.string(name)?;
        w.uuid(&topic_id.unwrap_or([0; 16]));
        w.error(code);
        w.nullable_string(None)?;
        w.tags()?;
    }
    w.tags()
}
