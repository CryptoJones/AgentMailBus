# Backlog

Synced with GitHub Issues.

- [#1](https://github.com/CryptoJones/AgentMailBus/issues/1) Confirm the dsh inbox socket frame against a live session.
- [#2](https://github.com/CryptoJones/AgentMailBus/issues/2) Confirm how Orca delivers into a live Grok session.
- [#4](https://github.com/CryptoJones/AgentMailBus/issues/4) Create the pass entry `agentmailbus/token` on each host. Do not commit the value.
- [#19](https://github.com/CryptoJones/AgentMailBus/issues/19) Advanced logging: `--verbose`/`--debug` flag, env override, and debug-level traces on the room/message paths (level is hardcoded INFO today; no `log.debug` calls in broker/relay).
- [#21](https://github.com/CryptoJones/AgentMailBus/issues/21) Fix SIGTERM shutdown: `await stop()` invokes an already-created coroutine (`'coroutine' object is not callable`); shutdown-path-only, pre-existing on main.
- [#22](https://github.com/CryptoJones/AgentMailBus/issues/22) `dsh`-style liveness is file-existence only — a half-dead session head-of-line-blocks its own inbox behind nack backoff while `who` still shows it online.
- [#24](https://github.com/CryptoJones/AgentMailBus/issues/24) Release-readiness for 1.0.0: document private rooms (PROTOCOL.md + README) and audit test coverage; verify/close room sub-issues #15/#16/#17.
- [#25](https://github.com/CryptoJones/AgentMailBus/issues/25) Set version 1.0.0 (single-source it) and add semver bump automation to the build (bump-my-version + release workflow + first `v1.0.0` tag).
