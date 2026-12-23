# broca settings

The Settings page shows one sentence per setting. This page explains the settings that need more than that, one heading per key path.

## `storage_sync.full_flush`

Flushes the drive's own write cache on every sync (`F_FULLFSYNC` on macOS), not only the operating system's. Turn it on for a machine that can lose power without warning, such as a desktop with no battery. It costs about 4 ms per sync.

## `chatgpt_force_https`

Sends ChatGPT requests over HTTPS instead of the WebSocket broca normally keeps open. broca reads it on every request, so a change takes effect at once.

## `account_selection.routing_module`

The routing module broca asks which account a run uses. When it's empty, broca uses the one module that serves the routing role.

## `import.roots`

The folders broca may read when it imports sessions from another tool (Claude Code, Codex, OpenCode, Pi). When it's empty, broca reads only from its own import folder (`import-sources/` in its state root).

## `harness_switch`

Lets a chat move between broca and another harness (Claude Code, OpenCode, and so on) without copying its older messages. broca reads it once at start. With it on, `role.describe` declares the `harness_move` and `sealed_history` groups and broca answers their operations. The setting is temporary: it goes away once moving chats is offered to everyone.

Don't turn it off while a chat is moving. broca then answers the next step of the move, such as reading the exported package, as `unknown_method`, so the move can't finish. The module that moves the chat has to abort it, which still works. Turning the setting off strands no chat, because broca still answers what ends a move that had already begun:

- `harness_move.abort` for a chat that a move has frozen, or that a move has brought to broca. The chat takes messages again, or the new session is deleted.
- `sealed_history.leave` for a chat that a move has frozen, after it has gone on elsewhere.
- `sealed_history.release_part` for the closed messages of a session that was left.

Every other operation of the two groups is an unknown method then, and so are these three for any other chat and for any caller who may not use them. Chats that moved while the setting was on keep reading and running as before.

## Updating an older settings file

Remove `bus_run_events_enabled`, `service_tier.enabled`, `llm_tools.advertise_tags`,
`llm_tools.image_references`, `tool_name_aliases`, and `session_storage.deployment_key_id`.
Remove the enclosing `service_tier` and `llm_tools` objects too; neither has any settings left.
Keep `session_storage.encryption` if you set it. A file that still contains the removed keys
is refused.

Run notices are published whenever the Message Bus is installed, and Model Runner uses the
service tier selected during routing. Decision-model tools always list their capabilities, and
classify and extract accept image references. Tool names are no longer configurable. New
encrypted data uses the lowest-numbered key Model Runner can read from the vault. Existing
sessions keep the keys they were written with.
