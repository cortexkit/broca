# broca settings

The Settings page shows one sentence per setting. This page explains the settings that need more than that, one heading per key path.

## `storage_sync.full_flush`

Flushes the drive's own write cache on every sync (`F_FULLFSYNC` on macOS), not only the operating system's. Turn it on for a machine that can lose power without warning, such as a desktop with no battery. It costs about 4 ms per sync.

## `chatgpt_force_https`

Sends ChatGPT requests over HTTPS instead of the WebSocket broca normally keeps open. broca reads it on every request, so a change takes effect at once.

## `session_storage.deployment_key_id`

Names the vault key that encrypts new sessions. When it's unset, broca uses the lowest-numbered deployment key the vault lets it read, and follows the vault's listing as it refreshes. That way, computers paired with the same keys agree without a settings change. Sessions already stored keep the key they were written with.

## `account_selection.routing_module`

The routing module broca asks which account a run uses. When it's empty, broca uses the one module that serves the routing role.

## `import.roots`

The folders broca may read when it imports sessions from another tool (Claude Code, Codex, OpenCode, Pi). When it's empty, broca reads only from its own import folder (`import-sources/` in its state root).
