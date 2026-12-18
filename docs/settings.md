# broca settings

The Settings page shows one sentence per setting. This page explains the settings that need more than that, one heading per key path.

## `storage_sync.full_flush`

Flushes the drive's own write cache on every sync (`F_FULLFSYNC` on macOS), not only the operating system's. Turn it on for a machine that can lose power without warning, such as a desktop with no battery. It costs about 4 ms per sync.

## `chatgpt_force_https`

Sends ChatGPT requests over HTTPS instead of the WebSocket broca normally keeps open. broca reads it on every request, so a change takes effect at once.


## `tool_results.cut`

Default: `false`. With the switch off, Model Runner keeps the earlier 65,536-byte
discard rule. Turn it on only after the tool providers this runner serves have
confirmed that they keep their model-visible replies within 51,200 bytes and
2,000 lines. With the switch on, the runner keeps the start of an oversized
provider result and adds a note with the omitted lines and bytes. Display history
also returns those counts as `cut` on the tool result.

Managed settings apply the switch to results received after the change, including
answers to calls already in flight. Changing it does not rewrite stored results.

## `account_selection.routing_module`

The routing module broca asks which account a run uses. When it's empty, broca uses the one module that serves the routing role.

## `import.roots`

The folders broca may read when it imports sessions from another tool (Claude Code, Codex, OpenCode, Pi). When it's empty, broca reads only from its own import folder (`import-sources/` in its state root).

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
