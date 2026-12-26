+++
title = "Upgrading to 0.43"
description = "Upgrade a Rust service from krafka 0.42 to 0.43: handle refusals returned by poll, and read the Kafka error code of an aborted transaction."
weight = 22

[extra]
slug_id = "upgrading"
seo_title = "Upgrade krafka: Migration Steps"
+++

Coming from 0.41 or earlier? Follow the
[0.42 guide](https://github.com/hupe1980/krafka/blob/v0.42.0/site/content/docs/upgrading.md)
first, then this page.

| 0.42 | 0.43 |
|---|---|
| a consume loop that ends on any error | handle [refusals](#handle-refusals-in-the-consume-loop) from `poll()`, `recv()` and the stream |
| `TransactionAbortable { message }` | `TransactionAbortable { code, message }`, with `code: Option<ErrorCode>` |
| `OutOfOrderSequence { topic, partition, message }` | the same with `code: ErrorCode` |
| `KrafkaError::out_of_order_sequence(topic, partition, message)` | `out_of_order_sequence(code, topic, partition, message)` |
| a match on an error's message text | [`broker_code()`](@/docs/errors.md#what-to-do-next) |
| abort, then repeat a transaction in smaller requests | nothing: the producer [splits a refused batch](@/docs/producer.md#idempotence) itself |

## Handle refusals in the consume loop

A `Consumer` or `ShareConsumer` that may not read a topic returns the broker's
error, once for each refused attempt. Poll on to keep the other partitions
flowing, or stop:

```rust,compile
use std::time::Duration;

loop {
    match consumer.poll(Duration::from_secs(1)).await {
        Ok(records) => println!("{} records", records.len()),
        Err(e) if e.is_authorization_error() => eprintln!("missing ACL: {e}"),
        Err(e) => return Err(e),
    }
}
```

See [Handling Poll Errors](@/docs/consumer.md#handling-poll-errors).
