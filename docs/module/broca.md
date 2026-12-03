# Model Runner

The Model Runner runs your agents' conversations with AI models. Its module id is `broca`, and
its program is `ck-broca`. It sends each prompt to the model, runs the tools the model asks for,
and feeds the results back until the turn is done. It keeps a log of each session, so after a
crash or a restart it can rebuild the run from that log.

## What it does

- **Runs sessions.** A session holds one conversation with a model. It can belong to a project
  folder. The Model Runner keeps the session's history, sends new prompts, runs the tools the
  model calls, and streams the reply to whoever is watching.
- **Recovers after a restart.** The Model Runner records what it needs to recover a run, and it
  records each tool call before sending it. After a crash or a restart, it rebuilds the run from
  its log. It never sends a tool call again just because it can't tell whether the call already
  ran. It may send an interrupted model request again; the provider may already have processed,
  and charged for, the earlier one. A crash can lose the unfinished part of a model reply.
- **Talks to many providers.** It speaks the Anthropic, OpenAI (Chat and Responses),
  ChatGPT/Codex, Gemini, Code Assist and Bedrock request formats.
- **Serves one-off model calls.** Programs and flows can classify, complete or extract text with
  one call (`llm_classify`, `llm_complete`, `llm_extract`), without a session.
- **Records usage.** Usage records carry the model, the login if one was used, the token counts
  the provider reported and how the usage is charged. A number the provider didn't report stays
  empty instead of becoming zero.
- **Imports conversations.** Sessions from OpenCode and Pi can be imported, so their history
  continues here.

Other modules work through it:

- **Agent Coordination** runs its agents, workers and sidekicks on it.
- **Context and Memory Manager** compacts long sessions, as each session's compaction provider.
- **Chat Views** reads and follows chats for the desktop and phone apps, and sends your
  messages into them.
- **Automations** runs flows and one-off model calls through it.
- **Spending Tracker** reads the usage records it writes.
- **Agents and Projects** moves agents and their sessions between computers.
- **Backup and Restore** backs up the sessions kept for backup.

The Model Runner reads logins from the **Credential Vault** and model facts from the
**Model Catalog**. It can ask **AI Model Routing** to pick the login for a run; some runs use a
pinned login instead. It asks **Browser and Computer Use** whether a run has read private
content, and files approval cards through **Approvals**.

## How to use it

You don't start the Model Runner yourself. The CortexKit daemon starts and supervises it, and
connects it to the other modules. You use it through the apps and through the modules that run
agents.

**Check that it's running:**

```sh
ck health broca --verbose
```

**Change a setting:** open the desktop app's Settings screen and pick Model Runner, or edit the
settings file. See [Settings](#settings).

**Keep sessions for backup:** by default, the Model Runner keeps each agent's main session
(session class `head`) for backup, unless it is short-lived. It also keeps imported sessions
for backup. To keep other session classes, add them to [`/backup_classes`](#/backup_classes).

**Import a session from a file:** file imports read from the folders you list in
[`/import/roots`](#/import/roots). If the list is empty, the Model Runner reads only from its
own import folder.

**Look at a session from the terminal:** use `broca-session`. See [Commands](#commands).

## Features

On every platform:

- Sessions use a durable log to recover runs and to record tool calls before they are sent.
- New sessions are encrypted by default.
- Sessions are kept in three places: ordinary sessions, sessions kept for backup, and short-lived
  sessions that are deleted when their retention time runs out. Short-lived sessions are never
  kept for backup.
- Only one `ck-broca` can serve a data folder at a time. A second copy fails to take the folder's
  lock and stops before opening any session data.

### macOS

- Releases are built for Apple silicon (`darwin-arm64`). The programs are signed and notarized.
- A successful in-place upgrade of the CortexKit daemon keeps the Model Runner and its active
  runs in the same process. If it can't reconnect, it stops and recovers as usual at its next
  start.
- [`/storage_sync/full_flush`](#/storage_sync/full_flush) can make each session-store sync also
  flush the drive's write cache.

### Linux

- Releases are built for `linux-x64` and `linux-arm64`. The release build checks that neither
  program needs glibc symbols newer than 2.34.
- A successful in-place upgrade of the CortexKit daemon keeps the Model Runner and its active
  runs in the same process. If it can't reconnect, it stops and recovers as usual at its next
  start.

### Windows

- Releases are built for `windows-x64` and `windows-arm64`.
- Private files are protected with access lists that give only your account and the system
  access.
- The Model Runner doesn't take part in an in-place daemon upgrade. When it starts again, it
  recovers its sessions from disk, as after any restart.
- Windows archives are built and checked. Releases mark them "release incomplete" because the
  native Windows release suite is not recorded as passed.

## Security

### What it can reach

- **Model providers**, usually over HTTPS or a WebSocket. The Model Catalog supplies the usual
  addresses. A provider override ([`/providers/base_url`](#/providers/base_url)) can use plain
  HTTP, and a gateway login supplies its own address.
- **Other modules, through the CortexKit daemon.** The daemon tells the Model Runner who is
  calling, and decides which calls reach it.
- **The message broker**, when [`/bus_run_events_enabled`](#/bus_run_events_enabled) is on. The
  Model Runner gets its bus credentials through the daemon and connects to the broker directly.
- **Credential Vault.** The Model Runner reads a login only when the vault has granted it access
  to that login. Knowing a login's id is not enough.
- **Files.** It keeps session data in its data folder. Its settings file, the daemon's
  connection file and optional request dumps can live elsewhere. Its file access is not limited
  to these folders.

### What it stores and where

The data folder is:

- macOS and Linux: `$XDG_DATA_HOME/cortexkit/broca` when `XDG_DATA_HOME` is set, otherwise
  `~/.local/share/cortexkit/broca`.
- Windows: `XDG_DATA_HOME` when it is set, otherwise `%APPDATA%`, otherwise
  `%USERPROFILE%\AppData\Roaming`, followed by `\cortexkit\broca`.
- A nonempty `BROCA_STATE_ROOT` sets the folder directly.

It holds your sessions: prompts, model replies, tool calls and their results. It also holds the
usage records, the approvals you gave, a copy of the model catalog, and daily log files in
`logs/`. Treat the folder as sensitive.

The Model Runner creates its folders and files so only your account can use them (`0700`
folders and `0600` files on macOS and Linux; on Windows, an access list for your account and the
system).

New sessions are encrypted by default. Each encrypted session has its own key, protected by a
storage key kept in the vault. You can turn encryption off for new sessions with
[`/session_storage/encryption`](#/session_storage/encryption).

Session usage records store token counts and billing details, not prices. One-off model calls
also record their computed spend.

### What it asks approval for

Browser and Computer Use marks runs that have read private content, and the Model Runner asks
it. Before a one-off model tool sends a call for such a run, the Model Runner checks the
provider:

- The provider ids `ollama`, `llama-cpp` and `local`, and the ids in
  [`/private_content_providers`](#/private_content_providers), skip the check.
- For any other provider, a run that already has a matching approval goes ahead. Otherwise, if
  the caller can wait, the Model Runner files an approval card through Approvals and holds the
  call for a limited time. The card names the provider, the model and where the private content
  came from. A caller that can't wait is refused.
- On the card you can deny the call, allow it for this run, or allow the provider for 24 hours.
  When the daemon identifies the project, you can also always allow it for that agent in that
  project.
- If the Model Runner can't find out what the run read, it refuses the call unless a matching
  approval is already in place. It shows no card in that case.
- A flow that has read private content can use the listed providers and the providers allowed
  by the flow version you approved. Flows get no approval cards.

### Known limits

- Unless a session restricts who can read it, any caller the daemon lets in can read the
  session, follow it and see its run status.
- In a session whose owning module the daemon has verified, only the owner can cancel runs or
  take back messages, along with callers allowed to interrupt it and a caller taking back its own
  message. Other sessions don't have this check.
- The vault's grants don't protect against a program running as your own user account. Such a
  program can read files your account can read. Protect your account, the daemon, the vault and
  the installed programs together.
- Session runs have no dollar cap. One-off model calls can carry a dollar limit.
- Two environment variables change where data goes. They are unset in a normal install, and
  anyone who can change the module's environment can set them:
  - `BROCA_PROVIDER_BASE_URL` is a test setting. It sends the session runner's model requests to
    one test address, without a vault login.
  - `BROCA_DUMP_REQUEST_DIR` writes unredacted model request bodies to a folder, except for
    short-lived sessions.
- A session stored without encryption has a check that catches damage, but not a deliberate edit.

## Settings

You can change these settings in the desktop app's Settings screen, or in the settings file. On
macOS and Linux the file is `~/.config/cortexkit/broca.jsonc`, or
`$XDG_CONFIG_HOME/cortexkit/broca.jsonc` when `XDG_CONFIG_HOME` is set. The file is JSON with
comments. If your daemon doesn't manage settings, `BROCA_CONFIG_PATH` can name a different file.

Each setting below says when a change takes effect:

- **Restart:** the setting is read when the Model Runner starts, so a change takes effect at its
  next start. It recovers its sessions from their logs, as after any restart.
- **At once:** a change to this setting on its own takes effect without a restart. If it comes
  together with a change that needs a restart, it waits for that restart.

A setting that a run has already fixed in place, such as its tool names or its address, keeps
its old value for that run.

Invalid settings are refused, and the error or the health details name the setting or the
section. When the daemon manages settings, the Model Runner may stay unready until it gets valid
settings, or keep running with its previous ones.

Older versions kept the file at `~/.config/cortexkit/broca/broca.jsonc`. If the new file is
missing and the old one exists, the Model Runner copies it to the new place and saves the
original bytes in its data folder. When the new file exists, edit that one.

### `/storage_sync`

How session storage makes its writes durable. Its one setting is
[`/storage_sync/full_flush`](#/storage_sync/full_flush).

### `/storage_sync/full_flush`

On macOS, also flushes the drive's write cache each time the session store syncs. It can protect
the latest synced writes in a power cut or a kernel panic, at the cost of slower syncs. Turn it
on for a Mac that can lose power without warning, such as one with no battery. It changes
nothing on Linux or Windows.

- Default: off
- Takes effect: restart

### `/service_tier`

Faster service tiers. Its one setting is [`/service_tier/enabled`](#/service_tier/enabled).

### `/service_tier/enabled`

Offers the faster service tiers a model has, and accepts a tier on each message: `standard`,
`fast` or `ultrafast`. A run keeps the tier it started with. When it's off, the Model Runner
keeps its older tier handling and doesn't offer these tiers.

- Default: off
- Takes effect: restart

### `/bus_run_events_enabled`

Publishes run notices on the message bus: when a run starts, pauses, makes progress, takes a
steering message or ends. Other modules can then react without asking for the run's status.
Leave it off until the message bus and its listener are set up on this machine; otherwise a
notice can go out before anything is listening.

- Default: off
- Takes effect: restart

### `/chatgpt_force_https`

Sends ChatGPT requests over HTTPS instead of the WebSocket the Model Runner normally keeps open.
Use it when the WebSocket connection has trouble.

- Default: off
- Takes effect: at once

### `/backup_classes`

The session classes whose sessions are kept for backup, which Backup and Restore backs up. Once
a session has a class, it keeps it. Changing the list doesn't move existing sessions.
Short-lived sessions are never kept for backup, even when their class is listed. Imported
sessions are kept for backup whatever this list says. Each class is 1 to 32 lowercase letters,
digits, `_` or `-`.

- Default: `head`
- Takes effect: restart

### `/private_content_providers`

The provider ids that may receive private content from the one-off model tools without asking.
The local provider ids `ollama`, `llama-cpp` and `local` are always allowed. Other providers
need an approval (see [What it asks approval for](#what-it-asks-approval-for)), or, for a flow,
a place in its approved version. Up to 16 provider ids.

- Default: `anthropic`, `anthropic-platform`
- Takes effect: restart

### `/llm_tools`

The one-off model tools the Model Runner offers to programs and flows: `llm_classify`,
`llm_complete` and `llm_extract`.

### `/llm_tools/advertise_tags`

Lists each model tool's tag in the tool list the Model Runner publishes.

- Default: off
- Takes effect: restart

### `/llm_tools/image_references`

Lets the classify and extract tools take image references as input.

- Default: off
- Takes effect: restart

### `/session_storage`

How new sessions are stored.

### `/session_storage/deployment_key_id`

Names the vault key, from 1 to 65535, that protects the key of each new encrypted session. When
it's unset, the Model Runner uses the lowest-numbered storage key it has loaded from the vault,
and follows changes to the vault's list. Sessions already stored keep the key they were written
with.

- Default: unset
- Takes effect: restart

### `/session_storage/encryption`

Whether new sessions are encrypted: `on` or `off`. A session keeps the mode it was created in,
so changing this leaves existing sessions as they are.

- Default: `on`
- Takes effect: restart

### `/account_selection`

How runs choose a provider account.

### `/account_selection/routing_module`

The routing module the Model Runner asks which account a run uses. When it's empty, the Model
Runner uses the one installed module that does routing.

- Default: empty
- Takes effect: restart

### `/import`

Session imports from files.

### `/import/roots`

The folders file imports may read from. Each entry is an absolute folder. When the list is
empty, the Model Runner reads only from its own import folder (`import-sources/` in its data
folder). After a successful import, it deletes the source file only when the file is in its own
import folder, and it never deletes a Pi journal.

- Default: empty
- Takes effect: restart

### `/max_same_account_wait`

How long a run may wait for its own account's usage limit to reset, instead of moving on.
Waiting on the same account keeps the provider's prompt cache useful, and a run never waits
past the point where that cache expires. Set it with
[`/max_same_account_wait/kind`](#/max_same_account_wait/kind):

- `minutes`: wait up to [`/max_same_account_wait/minutes`](#/max_same_account_wait/minutes).
- `max`: wait as long as the prompt cache lasts.

- Default: if you leave the setting out, a run waits up to 15 minutes
- Takes effect: restart

### `/max_same_account_wait/kind`

Which form [`/max_same_account_wait`](#/max_same_account_wait) takes: `minutes` or `max`.

- Default: none; required when you set the wait
- Takes effect: restart

### `/max_same_account_wait/minutes`

For the `minutes` form: the longest wait, in minutes. `0` turns the wait off.

- Default: none; required for the `minutes` form
- Takes effect: restart

### `/providers`

Changes a catalog provider's address, one entry per provider id, while keeping its request
format. Use it to send a provider's requests through a proxy, a relay or a local server.
Gateway logins still use the address on the login.

- Default: no entries
- Takes effect: restart. A run keeps the address it started with.

### `/providers/base_url`

The address for that provider: an absolute `http://` or `https://` URL.

- Default: none; required in each entry
- Takes effect: restart

### `/tool_name_aliases`

Renames tools in the requests sent to a provider, one entry per login route. A route is written
`<method>:<provider>`, such as `oauth:anthropic`. The methods are `apikey`, `oauth`,
`antigravity`, `chatgpt` and `gateway`. The model sees the new names; your history and the
tools themselves keep the original names. Each entry takes one form, chosen with
[`/tool_name_aliases/kind`](#/tool_name_aliases/kind):

- `names`: rename the tools listed in [`/tool_name_aliases/names`](#/tool_name_aliases/names).
- `prefix_all`: put [`/tool_name_aliases/prefix`](#/tool_name_aliases/prefix) before every
  tool name.

A run keeps the names it started with. A name that is invalid or clashes with another refuses
the message before anything is written.

- Default: no entries
- Takes effect: restart

### `/tool_name_aliases/kind`

Which form the entry takes: `names` or `prefix_all`.

- Default: none; required in each entry
- Takes effect: restart

### `/tool_name_aliases/names`

For the `names` form: each tool's name, mapped to the name sent to the provider. Use an empty
object to rename no tools.

- Default: none; required for the `names` form
- Takes effect: restart

### `/tool_name_aliases/prefix`

For the `prefix_all` form: the text put before every tool name.

- Default: none; required for this form
- Takes effect: restart

### `/anthropic_fallbacks`

What happens when an Anthropic model refuses a turn. Choose with
[`/anthropic_fallbacks/mode`](#/anthropic_fallbacks/mode), or with the older
[`/anthropic_fallbacks/server_side`](#/anthropic_fallbacks/server_side) and
[`/anthropic_fallbacks/refusal_resend`](#/anthropic_fallbacks/refusal_resend) settings. Don't
use both ways at once.

### `/anthropic_fallbacks/mode`

Who retries a refused turn:

- `client`: the Model Runner sends the refused turn again to another model, using the built-in
  model list.
- `server`: Anthropic hands the refused turn to another model itself.
- `off`: nobody retries it.

It can't be set beside `server_side` or `refusal_resend`; keep only `mode`.

- Default: unset, so the older settings decide
- Takes effect: restart

### `/anthropic_fallbacks/server_side`

Asks Anthropic to hand a refused turn to another model itself. It applies only where the Model
Catalog says the model supports it, and only on Anthropic sign-in (OAuth) routes.

- Default: off
- Takes effect: restart

### `/anthropic_fallbacks/refusal_resend`

Has the Model Runner send a refused turn again to another Anthropic model. Turn it on with
[`/anthropic_fallbacks/refusal_resend/enabled`](#/anthropic_fallbacks/refusal_resend/enabled),
and choose the models with
[`/anthropic_fallbacks/refusal_resend/models`](#/anthropic_fallbacks/refusal_resend/models).
An eligible Anthropic sign-in run resends the refused step once, to its mapped fallback model.

### `/anthropic_fallbacks/refusal_resend/enabled`

Turns the resend on. The model list does nothing while this is off.

- Default: off
- Takes effect: restart

### `/anthropic_fallbacks/refusal_resend/models`

Maps a refusing model to the model the turn is sent to. A list you set must not be empty, and
it replaces the built-in list.

- Default: `claude-opus-5-5`, `claude-opus-5`, `claude-fable-5` and `claude-fable-5-1` go to
  `claude-opus-4-8`
- Takes effect: restart

### `/cache`

Prompt cache settings.

### `/cache/provider_ttl`

The prompt-cache lifetimes the Model Runner may ask each provider for, one entry per provider
id. Your entries add to and replace the built-in ones; providers you don't list keep the
built-in behaviour. Each entry takes one form, chosen with
[`/cache/provider_ttl/kind`](#/cache/provider_ttl/kind):

- `markers`: the provider takes cache markers with a lifetime. A run asking for a `short`
  cache asks for the shortest lifetime in the entry, and a `long` cache for the longest. Set
  [`/cache/provider_ttl/primary`](#/cache/provider_ttl/primary) and
  [`/cache/provider_ttl/ephemeral`](#/cache/provider_ttl/ephemeral).
- `retention`: the provider takes a retention hint, which a `long` cache can send. Set
  [`/cache/provider_ttl/retention`](#/cache/provider_ttl/retention).

OpenAI's own API always uses `24h` for a `long` cache. Some providers use their own caching
instead.

- Default: no entries
- Takes effect: restart

### `/cache/provider_ttl/kind`

Which form the entry takes: `markers` or `retention`.

- Default: none; required in each entry
- Takes effect: restart

### `/cache/provider_ttl/primary`

For the `markers` form: the lifetime of the main cache markers, `5m` or `1h`.

- Default: none; required for this form
- Takes effect: restart

### `/cache/provider_ttl/ephemeral`

For the `markers` form: the lifetime of the short cache markers, `5m` or `1h`.

- Default: none; required for this form
- Takes effect: restart

### `/cache/provider_ttl/retention`

For the `retention` form: the retention hint a `long` cache can send. Empty sends none.

- Default: empty
- Takes effect: restart

### `/billing`

How usage is charged.

### `/billing/charge_basis`

How usage is charged, by provider id and then by login method (`apikey`, `oauth`,
`antigravity`, `chatgpt` or `gateway`). Each value is one of:

- `metered_api`: paid per token.
- `subscription_included`: covered by a subscription.
- `unknown`.

The Model Runner ships a table for the common providers. Your entries replace its rows for the
same provider and method. A pair in neither is `unknown`. The Model Runner records the charge
basis on the usage records it writes.

- Default: no entries
- Takes effect: restart

### `/context_management`

How a session's prompt is kept inside the model's context window. A session's first run fixes
this choice: when the first run doesn't name one, the Model Runner uses the project's entry or
the default. Imported history doesn't set it, and changing these settings never changes a
session that already has one.

This is the Model Runner's own setting. It is separate from the compaction that Context and
Memory Manager does for long sessions as their compaction provider.

### `/context_management/default`

The choice for every project not listed in
[`/context_management/projects`](#/context_management/projects). Pick a form with
[`/context_management/default/kind`](#/context_management/default/kind).

- Default: `none`
- Takes effect: restart

### `/context_management/default/kind`

Which form the default takes:

- `none`: no management. A run that fills the context window ends with an error.
- `compaction`: summarise and continue. Not available yet.
- `transform`: hand the prompt to another module to edit. The Model Runner no longer runs
  these.

Only `none` works today. The Model Runner refuses `compaction` and `transform` here, so set the
default and every project entry to `none`.

- Default: `none`
- Takes effect: restart

### `/context_management/default/provider`

For the `transform` form: the module that edits the prompt.

- Default: none; required for this form
- Takes effect: restart

### `/context_management/projects`

The choice for each project, keyed by the project's absolute folder starting with `/`. Windows
drive-letter paths are not accepted here. A project listed here uses its own choice instead of
[`/context_management/default`](#/context_management/default).

- Default: no entries
- Takes effect: restart

### `/context_management/projects/kind`

Which form the project's choice takes: `none`, `compaction` or `transform`, as described under
[`/context_management/default/kind`](#/context_management/default/kind). Only `none` works today.

- Default: `none`
- Takes effect: restart

### `/context_management/projects/provider`

For the `transform` form: the module that edits the prompt.

- Default: none; required for this form
- Takes effect: restart

## Commands

The Model Runner has no `ck` commands of its own. Use `ck health broca --verbose` to see its
health.

Releases also ship `broca-session`, a command-line client for looking at and managing sessions
on a running Model Runner. It talks to the module through the CortexKit daemon, so pass the
daemon's connection file (`subc-connection.json`) with `--subc`. For session commands, pick the
session with `--project-root` and `--session`, and add `--harness` if the session uses a harness
other than `broca`. Use the `broca-session` from the same release as your `ck-broca`;
`broca-session --version` shows its version.

Commands a person is most likely to use:

| Command | What it does |
|---|---|
| `status` | Shows the session's state, or one run's with `--run-id`. |
| `read` | Shows one page of message previews. `--from-ordinal` and `--limit` pick the page; `--json-events` prints the full page. It can also find a session by its id. |
| `result --run-id <id>` | Shows a run's state and, once it has ended, a summary of its final message. |
| `subscribe` | Follows the session's events. It stops when it sees one run finish or the stream closes; `--until-runs` changes when it stops. |
| `cancel --run-id <id>` | Cancels a run. |
| `credential-audit` | Lists the vault logins the Model Runner can see. It doesn't compare them with every login your settings or runs may use. Exits 0 when the audit found nothing, 1 on a finding or a command error, 2 when the audit got no answer. |
| `memory` | Shows the Model Runner's estimate of the memory held by open sessions and shared caches. |
| `restore-from-backup` | After the data folder's files come back from a backup, checks this session, or every stored session with `--all`. If files are missing, it can roll the session back to an earlier complete version, or drop the end of its log that needs the missing files and keep the dropped bytes beside the log. It doesn't repair every kind of damage. |
| `delete` | Deletes an idle session that has no queued message and no usage waiting to be exported. `--paused-run` also allows a paused run that isn't waiting on a tool provider. |

`broca-session --help` lists every command, including the ones meant for developers.

## Troubleshooting

`ck doctor` lists the Model Runner among the modules without checks of its own. Its generic
checks still apply: whether the program is installed, and whether the module is running and
healthy. For details, run:

```sh
ck health broca --verbose
```

**It reports "degraded" right after it starts.** When the daemon manages settings, the Model
Runner waits for usable settings before it serves sessions. Until then, health says what it is
waiting for, and session calls are asked to retry.

**A settings change didn't take effect.** Most settings apply only the next time the Model
Runner starts with the new settings. Health can list settings waiting for a restart, but not for
every change.

**Edits to the settings file do nothing.** Edit the file the Model Runner reads. By default
that is `~/.config/cortexkit/broca.jsonc` (or its `$XDG_CONFIG_HOME` equivalent). If the older
`~/.config/cortexkit/broca/broca.jsonc` also exists, the log warns that it no longer applies.

**It won't start or won't become ready.**

- A setting is invalid. The error or health details name the setting or the section. Fix it in
  the Settings screen or in the file.
- [`/context_management/default/kind`](#/context_management/default/kind) or a project's kind
  is `compaction` or `transform`. Only `none` works today.
- `BROCA_CONFIG_PATH` is set while the daemon manages the settings. Unset it.
- Another `ck-broca` is already using the same data folder. Only one may run per folder.

**Sessions refuse to open with `key_unavailable`.** Check that the vault is reachable and that
the Model Runner can read a correct, usable storage key. Storage keys are vault records named
`opaque:broca-deployment:<id>`. The Model Runner retries key loads without a restart. Turning
[`/session_storage/encryption`](#/session_storage/encryption) off changes only new sessions;
existing encrypted sessions still need their keys.

**A run fails because of a login.** Run `broca-session credential-audit` to see which logins the
vault lists for the Model Runner, and compare the list with the login the failed run names.

**ChatGPT runs keep losing their connection.** Turn on
[`/chatgpt_force_https`](#/chatgpt_force_https) on its own. It takes effect without a restart.

**A restored session is missing files.** Run `broca-session restore-from-backup` for that
session, or with `--all` to check every stored session. The command refuses some other kinds of
damage.
