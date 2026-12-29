+++
title = "Upgrading to 0.44"
description = "Upgrade a Rust service from krafka 0.43 to 0.44: the TLS backend is aws-lc-rs, with post-quantum key exchange. Keep ring, or bring your own provider."
weight = 22

[extra]
slug_id = "upgrading"
seo_title = "Upgrade krafka: Migration Steps"
+++

Coming from 0.42 or earlier? Follow the
[0.43 guide](https://github.com/hupe1980/krafka/blob/v0.43.1/site/content/docs/upgrading.md)
first, then this page.

| 0.43 | 0.44 |
|---|---|
| default features, with `ring` | default features, with `aws-lc-rs`; no code change |
| `default-features = false`, `features = ["rustls-aws-lc-rs"]` | remove both |
| `default-features = false`, `features = ["ring"]` | the same |
| to keep `ring` with the default features | `default-features = false`, `features = ["ring"]` |
| rustls older than 0.23.48 in `Cargo.lock` | `cargo update -p rustls` |

TLS 1.3 offers the post-quantum X25519MLKEM768 first, in a larger first
message. If a handshake hangs or resets, see
[Troubleshooting](@/docs/troubleshooting.md#the-tls-handshake-hangs-or-resets).
To use another rustls provider, see
[Bring your own provider](@/docs/authentication.md#bring-your-own-provider).
