# Avro with schemreg 0.11.0

From the repository root, run

```sh
cargo run --locked --manifest-path examples/schemreg/Cargo.toml
```

The example prepares the value subject, sends four orders using prefix
and header framing, then reads them with `poll` and the async typed hook.
It verifies offsets, headers, keys, quantities and writer-schema lookups.
The broker and registry run locally without Docker.

For a real application, supply your registry client and Kafka handle.
Keep the encoder alive after preparing it and reuse the decoder across
records. Configure timeouts for registry calls. See the
[cookbook](https://hupe1980.github.io/krafka/docs/cookbook/#use-a-schema-registry).
