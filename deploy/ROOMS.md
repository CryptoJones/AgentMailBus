# Private rooms rollout

The two user units in this directory need no room-specific configuration: `agentmailbus-broker.service` starts the broker with `examples/broker.toml` and `agentmailbus-relay.service` starts each host's relay with `examples/relay.toml`. Keep the token in `pass:agentmailbus/token` or a `file:` path outside the tree; room keys are supplied by joining agents and are never committed. Protocol `hello.v` stays `1`, and direct mail and broadcasts remain the default behavior.

Roll out in this order:

1. On the broker host, back up the live queue with SQLite's online backup, not a file copy: `sqlite3 ~/.local/share/agentmailbus/broker.db .backup ~/broker.db.bak`.
2. Install the rooms-capable package and restart the broker first: `systemctl --user restart agentmailbus-broker.service`. Its migration creates `rooms` and `room_members`, adds only missing columns, and backfills old room rows as `room_epoch='legacy'`. Startup clears stale live-session memberships and fails queued room copies; direct and broadcast queue semantics are unchanged.
3. Install the same package on each relay host and restart `agentmailbus-relay.service`. Existing session bindings and local relay sockets keep working. A relay older than room operations does not understand the new local socket operations; an older broker answers them through the broker link with `bad-type`.
4. Restart or refresh MCP servers, plugins, and harness clients last, then verify `agentmailbus rooms --help`, `agentmailbus join --from <name> --room <room>`, `agentmailbus room-send --from <name> --room <room> --text <text>`, `agentmailbus status --id <uuid>`, and `agentmailbus leave --from <name> --room <room>`.

Membership is live-session scoped. After a broker restart, relay disconnect, unregister, or leave, every agent must explicitly join its rooms again; no client auto-rejoins and an empty room is deleted. If room operations must be rolled back, stop issuing them and restore the previous broker package and backup. A pre-rooms broker answers room operation frames with `bad-type`, while v1 sends, broadcasts, directory queries, and receipts keep their existing contract. See `../PROTOCOL.md#private-rooms` and `../README.md#private-rooms`.
