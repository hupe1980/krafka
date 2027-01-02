+++
title = "Upgrading to 0.45"
description = "Upgrade a Rust service from krafka 0.44 to 0.45: one offset type for commits and transactions, list_offsets with Option, and aborting a transaction by producer."
weight = 22

[extra]
slug_id = "upgrading"
seo_title = "Upgrade krafka: Migration Steps"
+++

Coming from 0.43 or earlier? Follow the
[0.44 guide](https://github.com/hupe1980/krafka/blob/v0.44.0/site/content/docs/upgrading.md)
first, then this page.

| 0.44 | 0.45 |
|---|---|
| `TopicPartitionOffset::new(topic, partition, offset + 1)` | `(record.topic_partition(), record.next_offset())` |
| `producer.send_offsets(&offsets, &group)` | `producer.send_offsets(offsets, &group)`, or `&map` for a `HashMap` |
| `OffsetAndMetadata::with_epoch(offset, epoch)` | `OffsetAndMetadata::new(offset).with_leader_epoch(epoch)` |
| `OffsetAndMetadata::with_metadata(offset, note)` | `OffsetAndMetadata::new(offset).with_metadata(note)` |
| `list_offsets` result `Ok(listed)` | `Ok(Some(listed))`; `Ok(None)` when the log has no such offset |
| `abort_transaction("tx", options)` | `fence_producers(["tx"], options)` |
| `abort_transaction` on a hanging transaction | [`abort_transaction(AbortTransactionSpec::new(partition, state), options)`](@/docs/admin.md#ending-a-transaction) |
| `offsets_for_times(partitions, -1)` | `seek_to_end`, `seek_to_beginning` or `fetch_watermarks` |

A `poll()` no longer fails while the group coordinator is loading or
unreachable: it returns no records at its timeout, keeps trying to join, and
logs a warning.
