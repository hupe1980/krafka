//! Partition and log APIs: leader epochs, record deletion, partition growth,
//! elections, reassignments, log directories, partition descriptions and the
//! partition-leader side of transactions.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Bytes, BytesMut};

use super::Cx;
use crate::error::{ErrorCode, Result};
use crate::protocol::{AclOperation, AclOperations};
use crate::testing::handlers::denied;
use crate::testing::state::{PartitionState, ReassignmentState};

/// Bytes reported as each fake log directory's capacity (1 TiB).
const LOG_DIR_TOTAL_BYTES: i64 = 1 << 40;

/// Kafka's `ElectionType`.
const ELECTION_PREFERRED: i8 = 0;

/// `OffsetForLeaderEpoch` v2–v4: where each requested epoch ends in the
/// leader's log, from the partition's epoch history.
pub(super) fn offset_for_leader_epoch(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    if cx.version >= 3 {
        let _replica_id = r.i32()?;
    }
    let topics = r.array(|r| {
        let topic = r.string()?;
        let partitions = r.array(|r| {
            let partition = r.i32()?;
            let current_leader_epoch = r.i32()?;
            let leader_epoch = r.i32()?;
            r.tags()?;
            Ok((partition, current_leader_epoch, leader_epoch))
        })?;
        r.tags()?;
        Ok((topic, partitions))
    })?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(topics.len())?;
    for (topic, partitions) in &topics {
        cx.scope.partitions(topic, partitions.iter().map(|p| p.0));
        w.string(topic)?;
        w.len(partitions.len())?;
        for &(partition, current, requested) in partitions {
            let answer = match cx.leader_error(topic, partition) {
                Some(code) => Err(code),
                None if denied(cx.state, topic, AclOperation::Describe) => {
                    Err(ErrorCode::TopicAuthorizationFailed)
                }
                None => match cx.state.partition(topic, partition) {
                    Some(p) if current >= 0 && current != p.leader_epoch => {
                        Err(if current < p.leader_epoch {
                            ErrorCode::FencedLeaderEpoch
                        } else {
                            ErrorCode::UnknownLeaderEpoch
                        })
                    }
                    Some(p) => Ok(p.end_offset_for(requested)),
                    None => Err(ErrorCode::UnknownTopicOrPartition),
                },
            };
            let (code, (epoch, end_offset)) = match answer {
                Ok(found) => (ErrorCode::None, found),
                Err(code) => (code, (-1, -1)),
            };
            w.error(code);
            w.i32(partition);
            w.i32(epoch);
            w.i64(end_offset);
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `DeleteRecords` v0–v2: advance each partition's log start offset on its
/// leader. `-1` means the high watermark.
pub(super) fn delete_records(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let topics = r.array(|r| {
        let name = r.string()?;
        let partitions = r.array(|r| {
            let partition = r.i32()?;
            let offset = r.i64()?;
            r.tags()?;
            Ok((partition, offset))
        })?;
        r.tags()?;
        Ok((name, partitions))
    })?;
    let _timeout_ms = r.i32()?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(topics.len())?;
    for (name, partitions) in &topics {
        cx.scope.partitions(name, partitions.iter().map(|p| p.0));
        w.string(name)?;
        w.len(partitions.len())?;
        for &(partition, offset) in partitions {
            let (code, low_watermark) = match cx.leader_error(name, partition) {
                Some(code) => (code, -1),
                None => match cx.state.partition_mut(name, partition) {
                    Some(p) => delete_before(p, offset),
                    None => (ErrorCode::UnknownTopicOrPartition, -1),
                },
            };
            w.i32(partition);
            w.i64(low_watermark);
            w.error(code);
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// Move `p`'s log start offset to `offset`, dropping whole batches below it.
fn delete_before(p: &mut PartitionState, offset: i64) -> (ErrorCode, i64) {
    let offset = if offset == -1 { p.next_offset } else { offset };
    if offset < 0 || offset > p.next_offset {
        return (ErrorCode::OffsetOutOfRange, -1);
    }
    if offset > p.log_start_offset {
        p.log_start_offset = offset;
        p.log.retain(|batch| {
            let base = crate::testing::wire::batch_base_offset(batch).unwrap_or(0);
            base + crate::testing::wire::batch_record_count(batch).unwrap_or(0) > offset
        });
    }
    (ErrorCode::None, p.log_start_offset)
}

/// `CreatePartitions` v0–v3, on the controller: grow each topic to its new
/// count, with the requested replica assignments or round-robin leaders.
pub(super) fn create_partitions(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let topics = r.array(|r| {
        let name = r.string()?;
        let count = r.i32()?;
        let assignments = r.nullable_array(|r| {
            let brokers = r.i32_array()?;
            r.tags()?;
            Ok(brokers)
        })?;
        r.tags()?;
        Ok((name, count, assignments))
    })?;
    let _timeout_ms = r.i32()?;
    let validate_only = r.bool()?;
    r.tags()?;

    let mut seen = BTreeSet::new();
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(topics.len())?;
    for (name, count, assignments) in &topics {
        cx.scope.topic(name);
        let duplicate = !seen.insert(name.as_str());
        let result = match cx.controller_error() {
            Some(code) => Err((code, None)),
            None if duplicate => Err((
                ErrorCode::InvalidRequest,
                Some("duplicate topic in the request".to_string()),
            )),
            None => grow_topic(cx, name, *count, assignments.as_deref(), validate_only),
        };
        let (code, message) = result.err().unwrap_or((ErrorCode::None, None));
        w.string(name)?;
        w.error(code);
        w.nullable_string(message.as_deref())?;
        w.tags()?;
    }
    w.tags()
}

fn grow_topic(
    cx: &mut Cx<'_>,
    name: &str,
    count: i32,
    assignments: Option<&[Vec<i32>]>,
    validate_only: bool,
) -> std::result::Result<(), (ErrorCode, Option<String>)> {
    let online: Vec<i32> = cx
        .state
        .brokers
        .iter()
        .filter(|b| b.online)
        .map(|b| b.node_id)
        .collect();
    let known: BTreeSet<i32> = cx.state.brokers.iter().map(|b| b.node_id).collect();
    let Some(topic) = cx.state.topics.get_mut(name) else {
        return Err((ErrorCode::UnknownTopicOrPartition, None));
    };
    let current = topic.partitions.len();
    let target = usize::try_from(count).unwrap_or(0);
    if target <= current {
        let message = if target == current {
            format!("Topic already has {current} partitions.")
        } else {
            format!(
                "Topic currently has {current} partitions, which is higher than the requested {count}."
            )
        };
        return Err((ErrorCode::InvalidPartitions, Some(message)));
    }
    if let Some(assignments) = assignments {
        let bad = assignments.len() != target - current
            || assignments.iter().any(|replicas| {
                replicas.is_empty()
                    || replicas.iter().any(|id| !known.contains(id))
                    || replicas.iter().collect::<BTreeSet<_>>().len() != replicas.len()
            });
        if bad {
            return Err((
                ErrorCode::InvalidReplicaAssignment,
                Some(
                    "the assignment names an unknown broker, repeats one, or has the wrong length"
                        .to_string(),
                ),
            ));
        }
    }
    if validate_only {
        return Ok(());
    }
    for i in current..target {
        let replicas = match assignments.and_then(|a| a.get(i - current)) {
            Some(replicas) => replicas.clone(),
            None => vec![online.get(i % online.len().max(1)).copied().unwrap_or(0)],
        };
        let mut partition = PartitionState::new(replicas.first().copied().unwrap_or(0));
        partition.isr = replicas.clone();
        partition.replicas = replicas;
        topic.partitions.push(partition);
    }
    Ok(())
}

/// `ElectLeaders` v0–v2, on the controller: move leadership to the preferred
/// replica, or (unclean) to any online replica when the leader is lost.
pub(super) fn elect_leaders(cx: &mut Cx<'_>, body: &mut Bytes, out: &mut BytesMut) -> Result<()> {
    let mut r = cx.reader(body);
    let election_type = if cx.version >= 1 {
        r.i8()?
    } else {
        ELECTION_PREFERRED
    };
    let requested = r.nullable_array(|r| {
        let topic = r.string()?;
        let partitions = r.i32_array()?;
        r.tags()?;
        Ok((topic, partitions))
    })?;
    let _timeout_ms = r.i32()?;
    r.tags()?;

    let top_level = cx.controller_error();
    let every_partition = requested.is_none();
    let targets: Vec<(String, Vec<i32>)> = match requested {
        Some(requested) => requested,
        None if top_level.is_some() => Vec::new(),
        None => {
            let mut all: Vec<(String, Vec<i32>)> = cx
                .state
                .topics
                .iter()
                .map(|(name, t)| (name.clone(), (0..t.partitions.len() as i32).collect()))
                .collect();
            all.sort();
            all
        }
    };

    let mut results: Vec<(String, Vec<(i32, ErrorCode)>)> = Vec::new();
    for (topic, partitions) in &targets {
        cx.scope.partitions(topic, partitions.iter().copied());
        let mut answers = Vec::new();
        for &partition in partitions {
            let code = top_level.unwrap_or_else(|| elect(cx, topic, partition, election_type));
            // Asked for every partition, the controller reports only the
            // ones it acted on.
            if !(every_partition && code == ErrorCode::ElectionNotNeeded) {
                answers.push((partition, code));
            }
        }
        if !answers.is_empty() || !every_partition {
            results.push((topic.clone(), answers));
        }
    }

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    if cx.version >= 1 {
        w.error(top_level.unwrap_or(ErrorCode::None));
    }
    w.len(results.len())?;
    for (topic, answers) in &results {
        w.string(topic)?;
        w.len(answers.len())?;
        for &(partition, code) in answers {
            w.i32(partition);
            w.error(code);
            w.nullable_string(None)?;
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

fn elect(cx: &mut Cx<'_>, topic: &str, partition: i32, election_type: i8) -> ErrorCode {
    let online: BTreeSet<i32> = cx
        .state
        .brokers
        .iter()
        .filter(|b| b.online)
        .map(|b| b.node_id)
        .collect();
    let Some(p) = cx.state.partition_mut(topic, partition) else {
        return ErrorCode::UnknownTopicOrPartition;
    };
    if election_type == ELECTION_PREFERRED {
        let Some(&preferred) = p.replicas.first() else {
            return ErrorCode::PreferredLeaderNotAvailable;
        };
        if p.leader == preferred {
            return ErrorCode::ElectionNotNeeded;
        }
        if !online.contains(&preferred) || !p.isr.contains(&preferred) {
            return ErrorCode::PreferredLeaderNotAvailable;
        }
        p.move_leader(preferred);
        return ErrorCode::None;
    }
    if online.contains(&p.leader) {
        return ErrorCode::ElectionNotNeeded;
    }
    match p.replicas.iter().copied().find(|id| online.contains(id)) {
        Some(leader) => {
            p.move_leader(leader);
            p.isr = vec![leader];
            ErrorCode::None
        }
        None => ErrorCode::EligibleLeadersNotAvailable,
    }
}

/// `AlterPartitionReassignments` v0–v1, on the controller: hold a target
/// replica set per partition until [`complete_reassignments`], or cancel the
/// one in progress with null replicas.
///
/// [`complete_reassignments`]: crate::testing::FakeBroker::complete_reassignments
pub(super) fn alter_partition_reassignments(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let _timeout_ms = r.i32()?;
    let allow_rf_change = if cx.version >= 1 { r.bool()? } else { true };
    let topics = r.array(|r| {
        let name = r.string()?;
        let partitions = r.array(|r| {
            let index = r.i32()?;
            let replicas = r.nullable_array(|r| r.i32())?;
            r.tags()?;
            Ok((index, replicas))
        })?;
        r.tags()?;
        Ok((name, partitions))
    })?;
    r.tags()?;

    let top_level = cx.controller_error();
    let known: BTreeSet<i32> = cx.state.brokers.iter().map(|b| b.node_id).collect();
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    if cx.version >= 1 {
        w.bool(allow_rf_change);
    }
    w.error(top_level.unwrap_or(ErrorCode::None));
    w.nullable_string(None)?;
    let topics_out = if top_level.is_some() && cx.forced.is_none() {
        &[][..]
    } else {
        &topics[..]
    };
    w.len(topics_out.len())?;
    for (name, partitions) in topics_out {
        cx.scope.partitions(name, partitions.iter().map(|p| p.0));
        w.string(name)?;
        w.len(partitions.len())?;
        for (index, replicas) in partitions {
            let (code, message) = match top_level {
                Some(code) => (code, None),
                None => reassign(
                    cx,
                    name,
                    *index,
                    replicas.as_deref(),
                    allow_rf_change,
                    &known,
                ),
            };
            w.i32(*index);
            w.error(code);
            w.nullable_string(message)?;
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

fn reassign(
    cx: &mut Cx<'_>,
    topic: &str,
    partition: i32,
    replicas: Option<&[i32]>,
    allow_rf_change: bool,
    known: &BTreeSet<i32>,
) -> (ErrorCode, Option<&'static str>) {
    let Some(p) = cx.state.partition_mut(topic, partition) else {
        return (ErrorCode::UnknownTopicOrPartition, None);
    };
    let Some(target) = replicas else {
        return match p.reassignment.take() {
            Some(_) => (ErrorCode::None, None),
            None => (ErrorCode::NoReassignmentInProgress, None),
        };
    };
    let distinct: BTreeSet<i32> = target.iter().copied().collect();
    if target.is_empty() || distinct.len() != target.len() || !distinct.is_subset(known) {
        return (
            ErrorCode::InvalidReplicaAssignment,
            Some("the target names an unknown broker, repeats one, or is empty"),
        );
    }
    if !allow_rf_change && target.len() != p.replicas.len() {
        return (
            ErrorCode::InvalidReplicationFactor,
            Some("the reassignment would change the replication factor"),
        );
    }
    if target == p.replicas.as_slice() {
        p.reassignment = None;
        return (ErrorCode::None, None);
    }
    p.reassignment = Some(ReassignmentState {
        target: target.to_vec(),
        adding: target
            .iter()
            .copied()
            .filter(|id| !p.replicas.contains(id))
            .collect(),
        removing: p
            .replicas
            .iter()
            .copied()
            .filter(|id| !target.contains(id))
            .collect(),
    });
    (ErrorCode::None, None)
}

/// `ListPartitionReassignments` v0, on the controller: every held
/// reassignment, or those of the named partitions.
pub(super) fn list_partition_reassignments(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let _timeout_ms = r.i32()?;
    let requested = r.nullable_array(|r| {
        let name = r.string()?;
        let partitions = r.i32_array()?;
        r.tags()?;
        Ok((name, partitions))
    })?;
    r.tags()?;

    let top_level = cx.controller_error();
    let mut found: BTreeMap<String, Vec<(i32, Vec<i32>, ReassignmentState)>> = BTreeMap::new();
    for (name, partitions) in requested.iter().flatten() {
        cx.scope.partitions(name, partitions.iter().copied());
    }
    if top_level.is_none() {
        for (name, topic) in &cx.state.topics {
            for (index, p) in topic.partitions.iter().enumerate() {
                let index = index as i32;
                let wanted = requested.as_ref().is_none_or(|req| {
                    req.iter()
                        .any(|(n, parts)| n == name && parts.contains(&index))
                });
                if let Some(r) = p.reassignment.as_ref().filter(|_| wanted) {
                    found.entry(name.clone()).or_default().push((
                        index,
                        p.replicas.clone(),
                        r.clone(),
                    ));
                }
            }
        }
    }

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.error(top_level.unwrap_or(ErrorCode::None));
    w.nullable_string(None)?;
    w.len(found.len())?;
    for (name, partitions) in &found {
        w.string(name)?;
        w.len(partitions.len())?;
        for (index, replicas, r) in partitions {
            // During a reassignment the replica set is the union of the old
            // and the new replicas.
            let mut all = replicas.clone();
            all.extend(r.adding.iter().copied().filter(|id| !replicas.contains(id)));
            w.i32(*index);
            w.i32_array(&all)?;
            w.i32_array(&r.adding)?;
            w.i32_array(&r.removing)?;
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `DescribeLogDirs` v1–v5: the replicas this broker holds, per directory.
pub(super) fn describe_log_dirs(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let requested = r.nullable_array(|r| {
        let topic = r.string()?;
        let partitions = r.i32_array()?;
        r.tags()?;
        Ok((topic, partitions))
    })?;
    r.tags()?;
    for (topic, partitions) in requested.iter().flatten() {
        cx.scope.partitions(topic, partitions.iter().copied());
    }

    // dir → topic → [(partition, size)]
    let mut dirs: BTreeMap<String, BTreeMap<String, Vec<(i32, i64)>>> = cx
        .state
        .log_dirs
        .iter()
        .map(|d| (d.clone(), BTreeMap::new()))
        .collect();
    if cx.forced.is_none() {
        for (name, topic) in &cx.state.topics {
            for (index, p) in topic.partitions.iter().enumerate() {
                let index = index as i32;
                let wanted = requested.as_ref().is_none_or(|req| {
                    req.iter()
                        .any(|(n, parts)| n == name && parts.contains(&index))
                });
                if !wanted || !p.replicas.contains(&cx.node_id) {
                    continue;
                }
                let size = p.log.iter().map(|b| b.len() as i64).sum();
                let dir = cx
                    .state
                    .replica_log_dir(name, index, cx.node_id)
                    .to_string();
                dirs.entry(dir)
                    .or_default()
                    .entry(name.clone())
                    .or_default()
                    .push((index, size));
            }
        }
    }

    let code = cx.forced.unwrap_or(ErrorCode::None);
    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    if cx.version >= 3 {
        w.error(code);
    }
    w.len(dirs.len())?;
    for (dir, topics) in &dirs {
        w.error(code);
        w.string(dir)?;
        w.len(topics.len())?;
        let mut used = 0;
        for (name, partitions) in topics {
            w.string(name)?;
            w.len(partitions.len())?;
            for &(index, size) in partitions {
                used += size;
                w.i32(index);
                w.i64(size);
                w.i64(0); // offset_lag
                w.bool(false); // is_future_key
                w.tags()?;
            }
            w.tags()?;
        }
        if cx.version >= 4 {
            w.i64(LOG_DIR_TOTAL_BYTES);
            w.i64(LOG_DIR_TOTAL_BYTES - used);
        }
        if cx.version >= 5 {
            w.bool(false); // is_cordoned
        }
        w.tags()?;
    }
    w.tags()
}

/// `AlterReplicaLogDirs` v1–v2: move this broker's replicas between its log
/// directories. The move completes at once.
pub(super) fn alter_replica_log_dirs(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let dirs = r.array(|r| {
        let path = r.string()?;
        let topics = r.array(|r| {
            let name = r.string()?;
            let partitions = r.i32_array()?;
            r.tags()?;
            Ok((name, partitions))
        })?;
        r.tags()?;
        Ok((path, topics))
    })?;
    r.tags()?;

    let mut results: Vec<(String, Vec<(i32, ErrorCode)>)> = Vec::new();
    for (path, topics) in &dirs {
        for (name, partitions) in topics {
            cx.scope.partitions(name, partitions.iter().copied());
            let mut answers = Vec::new();
            for &partition in partitions {
                let code = cx.forced.unwrap_or_else(|| {
                    let hosted = cx
                        .state
                        .partition(name, partition)
                        .map(|p| p.replicas.contains(&cx.node_id));
                    match hosted {
                        None => ErrorCode::UnknownTopicOrPartition,
                        Some(false) => ErrorCode::ReplicaNotAvailable,
                        Some(true) if !cx.state.log_dirs.contains(path) => {
                            ErrorCode::LogDirNotFound
                        }
                        Some(true) => {
                            cx.state
                                .replica_log_dirs
                                .insert((name.clone(), partition, cx.node_id), path.clone());
                            ErrorCode::None
                        }
                    }
                });
                answers.push((partition, code));
            }
            match results.iter_mut().find(|(n, _)| n == name) {
                Some((_, existing)) => existing.extend(answers),
                None => results.push((name.clone(), answers)),
            }
        }
    }

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(results.len())?;
    for (name, answers) in &results {
        w.string(name)?;
        w.len(answers.len())?;
        for &(partition, code) in answers {
            w.i32(partition);
            w.error(code);
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `DescribeTopicPartitions` v0: topics in name order, paged by a partition
/// limit and a cursor. An empty topic list describes every topic.
pub(super) fn describe_topic_partitions(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let mut names = r.array(|r| {
        let name = r.string()?;
        r.tags()?;
        Ok(name)
    })?;
    let limit = r.i32()?;
    let cursor = match r.i8()? {
        -1 => None,
        _ => {
            let topic = r.string()?;
            let partition = r.i32()?;
            r.tags()?;
            Some((topic, partition))
        }
    };
    r.tags()?;
    for name in &names {
        cx.scope.topic(name);
    }
    if names.is_empty() && cx.forced.is_none() {
        names = cx.state.topics.keys().cloned().collect();
    }
    names.sort();
    names.dedup();

    let mut budget = usize::try_from(limit).unwrap_or(0).clamp(1, 2000);
    let mut next_cursor = None;
    let mut w = cx.writer(out);
    let mut described = Vec::new();
    for name in names {
        let first = match &cursor {
            Some((topic, _)) if name < *topic => continue,
            Some((topic, partition)) if name == *topic => usize::try_from(*partition).unwrap_or(0),
            _ => 0,
        };
        if budget == 0 {
            next_cursor = Some((name, 0));
            break;
        }
        let topic = cx.state.topics.get(&name).filter(|_| cx.forced.is_none());
        let count = topic.map_or(0, |t| t.partitions.len());
        let last = count.min(first + budget);
        budget -= last.saturating_sub(first);
        if last < count {
            next_cursor = Some((name.clone(), last as i32));
        }
        described.push((name, first..last));
        if next_cursor.is_some() {
            break;
        }
    }

    w.i32(0); // throttle_time_ms
    w.len(described.len())?;
    for (name, range) in &described {
        let topic = cx.state.topics.get(name).filter(|_| cx.forced.is_none());
        let code = match (cx.forced, topic) {
            (Some(code), _) => code,
            (None, None) => ErrorCode::UnknownTopicOrPartition,
            (None, Some(t)) if !t.describable() => ErrorCode::TopicAuthorizationFailed,
            (None, Some(_)) => ErrorCode::None,
        };
        let topic = topic.filter(|_| code.is_ok());
        w.error(code);
        w.nullable_string(Some(name))?;
        w.uuid(&topic.map_or([0; 16], |t| t.topic_id));
        w.bool(super::super::handlers::is_internal_topic(name));
        let partitions: &[PartitionState] = topic
            .and_then(|t| t.partitions.get(range.clone()))
            .unwrap_or(&[]);
        w.len(partitions.len())?;
        for (offset, p) in partitions.iter().enumerate() {
            let offline: Vec<i32> = p
                .replicas
                .iter()
                .copied()
                .filter(|id| cx.state.broker(*id).is_none_or(|b| !b.online))
                .collect();
            w.error(ErrorCode::None);
            w.i32((range.start + offset) as i32);
            w.i32(p.leader);
            w.i32(p.leader_epoch);
            w.i32_array(&p.replicas)?;
            w.i32_array(&p.isr)?;
            w.nullable_len(None)?; // eligible_leader_replicas
            w.nullable_len(None)?; // last_known_elr
            w.i32_array(&offline)?;
            w.tags()?;
        }
        // Kafka computes the mask on every DescribeTopicPartitions response.
        w.i32(topic.map_or(i32::MIN, |t| {
            AclOperations::to_wire(t.authorized_operations)
        }));
        w.tags()?;
    }
    match &next_cursor {
        None => w.i8(-1),
        Some((topic, partition)) => {
            w.i8(1);
            w.string(topic)?;
            w.i32(*partition);
            w.tags()?;
        }
    }
    w.tags()
}

/// `DescribeProducers` v0, on each partition's leader: the producer state it
/// keeps for idempotence and transactions.
pub(super) fn describe_producers(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let topics = r.array(|r| {
        let name = r.string()?;
        let partitions = r.i32_array()?;
        r.tags()?;
        Ok((name, partitions))
    })?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.i32(0); // throttle_time_ms
    w.len(topics.len())?;
    for (name, partitions) in &topics {
        cx.scope.partitions(name, partitions.iter().copied());
        w.string(name)?;
        w.len(partitions.len())?;
        for &partition in partitions {
            let error = cx.leader_error(name, partition);
            let mut producers: Vec<(i64, i16, i32, i32, i64)> = Vec::new();
            if let (None, Some(p)) = (error, cx.state.partition(name, partition)) {
                for (&producer_id, entry) in &p.producers {
                    let last_sequence = entry.batches.back().map_or(-1, |b| b.last_sequence);
                    let txn_start = p.open_transactions.get(&producer_id).copied().unwrap_or(-1);
                    producers.push((
                        producer_id,
                        entry.epoch,
                        last_sequence,
                        entry.coordinator_epoch,
                        txn_start,
                    ));
                }
                producers.sort_unstable();
            }
            w.i32(partition);
            w.error(error.unwrap_or(ErrorCode::None));
            w.nullable_string(None)?;
            w.len(producers.len())?;
            for (producer_id, epoch, last_sequence, coordinator_epoch, txn_start) in producers {
                w.i64(producer_id);
                w.i32(i32::from(epoch));
                w.i32(last_sequence);
                w.i64(-1); // last_timestamp: not tracked
                w.i32(coordinator_epoch);
                w.i64(txn_start);
                w.tags()?;
            }
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}

/// `WriteTxnMarkers` v1–v2, on each partition's leader: write a commit or
/// abort marker for a producer, as the transaction coordinator does and as
/// an administrative abort does.
///
/// A marker from an older producer epoch is `INVALID_PRODUCER_EPOCH`; one
/// from an older coordinator epoch than the partition last saw is
/// `TRANSACTION_COORDINATOR_FENCED`.
pub(super) fn write_txn_markers(
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Result<()> {
    let mut r = cx.reader(body);
    let version = cx.version;
    let markers = r.array(|r| {
        let producer_id = r.i64()?;
        let producer_epoch = r.i16()?;
        let committed = r.bool()?;
        let topics = r.array(|r| {
            let name = r.string()?;
            let partitions = r.i32_array()?;
            r.tags()?;
            Ok((name, partitions))
        })?;
        let coordinator_epoch = r.i32()?;
        if version >= 2 {
            let _transaction_version = r.i8()?;
        }
        r.tags()?;
        Ok((
            producer_id,
            producer_epoch,
            committed,
            topics,
            coordinator_epoch,
        ))
    })?;
    r.tags()?;

    let mut w = cx.writer(out);
    w.len(markers.len())?;
    for (producer_id, producer_epoch, committed, topics, coordinator_epoch) in &markers {
        w.i64(*producer_id);
        w.len(topics.len())?;
        for (name, partitions) in topics {
            cx.scope.partitions(name, partitions.iter().copied());
            w.string(name)?;
            w.len(partitions.len())?;
            for &partition in partitions {
                let code = cx.leader_error(name, partition).unwrap_or_else(|| {
                    let Some(p) = cx.state.partition_mut(name, partition) else {
                        return ErrorCode::UnknownTopicOrPartition;
                    };
                    match p.producers.get(producer_id) {
                        Some(entry) if entry.epoch > *producer_epoch => {
                            ErrorCode::InvalidProducerEpoch
                        }
                        Some(entry) if entry.coordinator_epoch > *coordinator_epoch => {
                            ErrorCode::TransactionCoordinatorFenced
                        }
                        _ => {
                            p.append_marker_at(
                                *committed,
                                *producer_id,
                                *producer_epoch,
                                *coordinator_epoch,
                            );
                            ErrorCode::None
                        }
                    }
                });
                w.i32(partition);
                w.error(code);
                w.tags()?;
            }
            w.tags()?;
        }
        w.tags()?;
    }
    w.tags()
}
