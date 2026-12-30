# Model Runner

The Model Runner is what lets your Fonsos think: it sends what you write to an AI model, runs the
tools the model asks for, and brings the reply back into the chat. A Fonso is an AI partner you
work with over time in the Alfonso app. In commands and file names the Model Runner is called
`broca`.

## What it does

- **Runs your chats.** It keeps each chat's history, sends your messages to the model, runs the
  tools the model calls, and shows the reply while it is being written.
- **Drops an answer you stop.** When you stop a reply while the model is still writing, or
  interrupt it with a new message, the unfinished words, thinking and half-finished tool calls
  aren't saved in the chat, and the model isn't told you stopped it — it only sees what you
  write next. An app may still show the words you already saw appear, in grey and marked as
  "the model doesn't have it": the Model Runner declares `stopped_reply` to say that what an
  app saw live is never what the model keeps. A reply whose tool had already started stays
  with that call and its result, because the model needs to know what ran. A reply cut off by
  a crash or a lost connection is asked for again rather than dropped.
- **Goes on after a restart.** After a crash or a restart it picks up each unfinished turn from its
  own log. It never runs a tool again just because it can't tell whether the tool already ran. It
  may ask the model again for a reply that was cut off; the provider may already have charged for
  the first one.
- **Waits until the internet is back.** Without a connection a chat waits, for an hour or for a
  weekend, and goes on by itself. See [Troubleshooting](#troubleshooting).
- **Talks to many providers.** Anthropic, OpenAI, ChatGPT, Google Gemini, Amazon Bedrock, and
  many whose service works like OpenAI's.
- **Answers single questions for programs.** Automations and programs can have a text classified,
  completed or searched for facts with one call, without a chat.
- **Records usage.** For each reply it notes the model, the sign-in, the number of tokens the
  provider reported, and how the usage is charged. A number the provider didn't report stays empty
  instead of becoming zero.
- **Brings in older conversations.** Chats from OpenCode and Pi can be imported and go on here.
- **Lets a model work for hours.** GPT-6.3 Astra can take up to 24 hours for one turn and pace
  itself. That costs more tokens than an ordinary turn.

Other modules work through it:

- **Agent Coordination** runs Fonsos, workers and sidekicks on it.
- **Context and Memory Manager** summarizes long chats, so that they fit into the model.
- **Chat Views** shows your chats in the apps, and sends your messages into them.
- **Automations** runs flows and one-off model calls through it.
- **Spending Tracker** reads the usage records it writes.
- **Fonsos and Projects** moves Fonsos and their chats between computers.
- **Backup and Restore** backs up your Fonsos' chats.

The Model Runner reads logins from the **Credential Vault** and model facts from the
**Model Catalog**. It can ask **AI Model Routing** which login a turn uses. It asks **Browser
and Computer Use** whether a run has read private content, and files approval cards through
**Approvals**.

## How to use it

You don't start the Model Runner yourself. The CortexKit service starts and supervises it, and
connects it to the other modules. You use it when you chat with a Fonso in Alfonso.

**Check that it's running.** Open a terminal on the computer where CortexKit runs, and type:

```sh
ck health broca --verbose
```

**Change a setting.** In the Alfonso app, open Settings, then Model Runner. Each setting is
explained under [Settings](#settings).

**Choose which chats are backed up.** Every Fonso's main chat is, and so is every chat you
imported. The chats of the workers it sends out aren't. To add other kinds of chats, see
[`/backup_classes`](#/backup_classes).

**Import a chat from a file.** The Model Runner reads files only from its own import folder and
from the folders you list in [`/import/roots`](#/import/roots).

## Features

On every platform:

- A session is one chat as the Model Runner stores it. New sessions are encrypted by default.
- Sessions are kept in three places: ordinary sessions, sessions kept for backup, and short-lived
  sessions, which are deleted when their time runs out and never backed up.
- Only one Model Runner can use a data folder at a time. A second copy stops before it opens any
  chat.

### macOS

- Releases are built for Apple silicon (`darwin-arm64`). The programs are signed and notarized.
- A successful in-place upgrade of the CortexKit service keeps the Model Runner and its active
  runs in the same process. If it can't reconnect, it stops and recovers as usual at its next
  start.
- [`/storage_sync/full_flush`](#/storage_sync/full_flush) can make each session-store sync also
  flush the drive's write cache.

### Linux

- Releases are built for `linux-x64` and `linux-arm64`, for distributions with glibc 2.34 or
  newer (Ubuntu 22.04, Debian 12, Fedora 35 and later).
- A successful in-place upgrade of the CortexKit service keeps the Model Runner and its active
  runs in the same process. If it can't reconnect, it stops and recovers as usual at its next
  start.

### Windows

- Releases are built for `windows-x64` and `windows-arm64`.
- Private files are protected with access lists that give only your account and the system
  access.
- The Model Runner doesn't take part in an in-place upgrade of the CortexKit service. When it
  starts again, it recovers its sessions from disk, as after any restart.

## Security

### What it can reach

- **Model providers**, usually over HTTPS or a WebSocket. The Model Catalog supplies the usual
  addresses. A provider override ([`/providers/base_url`](#/providers/base_url)) can use plain
  HTTP, and a gateway login supplies its own address.
- **`models.cortexkit.io`**, only while a message can't reach its provider, to find out whether
  the computer has a connection at all. The Model Runner opens a connection to it and to the
  provider (or to the proxy, when one is set) and closes it again without sending anything.
- **The proxy of your network**, when one is set on this computer. See
  [Behind a proxy](#behind-a-proxy).
- **Other modules, through the CortexKit service.** The service tells the Model Runner who is
  calling, and decides which calls reach it.
- **The message broker**, when the Message Bus is installed. The Model Runner publishes run
  notices there so other modules can react without polling. It gets bus credentials through
  the service and then connects to the broker directly.
- **Credential Vault.** The Model Runner reads a login only when the vault has granted it access
  to that login. Knowing a login's id is not enough.
- **Files.** It keeps session data in its data folder. Its settings file, the service's
  connection file and optional request dumps can live elsewhere. Its file access is not limited
  to these folders.

Model Runner accepts a provider's security certificate when either its built-in list or this
computer's own certificate list trusts it; it asks this computer's list only when the built-in
list doesn't know who issued the certificate. It therefore works behind a company proxy or an
antivirus program that inspects encrypted connections, using the certificates the computer
accepts. Whoever manages this computer's certificate list (its administrator or your company) can
then read what goes through such a connection, as they can with your browser: your messages, files
and pictures, the results of tools, the model's answers, and the sign-in or key for that provider.

#### Behind a proxy

Some company networks let programs reach the internet only through a proxy. The Model Runner uses
the proxy that is set on this computer for every connection to an AI provider. It takes the first
of these that is set:

1. the variable `HTTPS_PROXY` (`HTTP_PROXY` for a provider with an `http://` address),
2. the variable `ALL_PROXY`,
3. on macOS and Windows, the proxy in the computer's network settings.

Hosts in the variable `NO_PROXY` are reached directly, and so are the exceptions in the network
settings when the proxy comes from there. This computer and private addresses in your own network
never go through the proxy.

- A change of the network settings counts for new connections after at most 30 seconds. A variable
  counts from the next start of the Model Runner, and only if the program that starts it, the
  CortexKit service, has it.
- HTTP, HTTPS and SOCKS5 proxies work. If the proxy wants a name and password, put them into the
  variable: `HTTPS_PROXY=http://name:password@proxy.example:8080`. The Model Runner never shows or
  logs them. It can't sign in to a proxy with your Windows account.
- If the proxy fails, the Model Runner never goes around it.
- A script that chooses the proxy (a PAC file or "automatic detection") isn't run. When nothing
  else is set, the Model Runner connects directly.

What each error of a proxy means is under [Troubleshooting](#troubleshooting).

### What it stores and where

The data folder is:

- macOS and Linux: `$XDG_DATA_HOME/cortexkit/broca` when `XDG_DATA_HOME` is set, otherwise
  `~/.local/share/cortexkit/broca`.
- Windows: `%LOCALAPPDATA%\cortexkit\broca` by default. A nonempty `XDG_DATA_HOME` replaces
  `LOCALAPPDATA` as the base folder. If neither has a value, the base folder is
  `%USERPROFILE%\AppData\Local`, or `%HOME%\.local\share` if `USERPROFILE` has no value either.
  The data folder is `cortexkit\broca` under the base folder.
- A nonempty `BROCA_STATE_ROOT` sets the folder directly.

It holds your sessions: prompts, model replies, tool calls and their results. It also holds the
usage records, the approvals you gave, a copy of the model catalog, and daily log files in
`logs/`. Treat the folder as sensitive.

The Model Runner creates its folders and files so only your account can use them (`0700`
folders and `0600` files on macOS and Linux; on Windows, an access list for your account and the
system).

A module that you allowed to change your messages does so before the Model Runner stores them. What
it takes out, a password for example, is kept nowhere: not in the session, the queue or the log. The
session only notes which module changed the message. If a module has to see every message and can't
be used, the message isn't accepted, and nothing of it is stored.

New sessions are encrypted by default. Each encrypted session has its own key, protected by a
storage key kept in the vault. You can turn encryption off for new sessions with
[`/session_storage/encryption`](#/session_storage/encryption).

Deleting a chat deletes its messages, tool results and files. The instructions and the tool list that a
chat started with are stored once for all chats that share them, and stay in the data folder. They are
encrypted, unless encryption is off for that chat.

A tool can answer with more text than a model takes in. The Model Runner then cuts the answer and
writes the whole text into a file, so that the model can read on, if a tool of the chat can open
such files. The files are in `cortexkit/tool-outputs/broca` in the same base folder as the data
folder, also when `BROCA_STATE_ROOT` moves the data folder. **They are not encrypted**, because
another program has to read them; only your account can open them. Each one is deleted after seven
days, or earlier when its chat is deleted or all of them together take more than 200 MB. A chat
that moves to another computer doesn't take them along, and a chat that keeps nothing has none.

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
  When the CortexKit service identifies the project, you can also choose **Always allow for
  this Fonso in this project**.
- If Browser and Computer Use can't verify the session, the Model Runner stops the call
  without sending anything to the provider or filing a card. The caller can retry with the
  same call key. Other failures to find out what the run read leave the existing consent rules
  in place: with no known source, the call needs an existing matching approval and shows no card.
- A flow that has read private content can use the listed providers and the providers allowed
  by the flow version you approved. Flows get no approval cards.

Approvals can revoke saved grants even when the Model Runner is offline (`grant-revoke/v1`).
When it starts, the Model Runner first catches up on pending revokes. A call relying on a saved
approval waits up to two seconds for this catch-up, then follows the ordinary rules for a call
without an approval. Saved denials still apply. Once the Model Runner has caught up, a later bus
outage does not suspend saved approvals. The direct `permissions.revoke` operation is unchanged.

### Known limits

- Unless a session restricts who can read it, any caller the service lets in can read the
  session, follow it and see its run status.
- In a session whose owning module the service has verified, only the owner can cancel runs,
  take back messages or ask for a paid refresh of the prompt cache, along with callers allowed to
  interrupt it and a caller taking back its own message. Other sessions don't have this check.
- The vault's grants don't protect against a program running as your own user account. Such a
  program can read files your account can read. Protect your account, the service, the vault and
  the installed programs together.
- A spending limit is not a guaranteed cap. The Spending Tracker checks estimated costs. The
  provider can charge more than the estimate. If the tracker does not answer in time, a model
  request can still go out. For a hard cap, use the provider's spending controls if available.
  A program can also set its own dollar limit on a one-off model call.
- Two environment variables change where data goes. They are unset in a normal install, and
  anyone who can change the module's environment can set them:
  - `BROCA_PROVIDER_BASE_URL` is a test setting. It sends the session runner's model requests to
    one test address, without a vault login.
  - `BROCA_DUMP_REQUEST_DIR` writes unredacted model request bodies to a folder, except for
    short-lived sessions.
- A session stored without encryption has a check that catches damage, but not a deliberate edit.

## Settings

You can change these settings in the Alfonso app (Settings, then Model Runner), or in the
settings file. On macOS and Linux the file is `~/.config/cortexkit/broca.jsonc`, or
`$XDG_CONFIG_HOME/cortexkit/broca.jsonc` when `XDG_CONFIG_HOME` is set. On Windows the file is
`%APPDATA%\cortexkit\broca.jsonc`. The file is JSON with comments.

Each setting below says when a change takes effect:

- **Restart:** the setting is read when the Model Runner starts, so a change takes effect at its
  next start. It recovers its sessions from their logs, as after any restart.
- **At once:** a change to this setting on its own takes effect without a restart. If it comes
  together with a change that needs a restart, it waits for that restart.

A setting that a run has already fixed in place, such as its provider address, keeps its old
value for that run.

Invalid settings are refused, and the error or the health details name the setting or the
section. When the CortexKit service manages settings, the Model Runner may stay unready until
it gets valid settings, or keep running with its previous ones.

The app groups settings into sections. **Simple** shows the everyday choices, **Advanced** adds
provider and project policy, and **Expert** shows every setting. See
[settings](https://github.com/cortexkit/broca/blob/master/docs/settings.md) for keys that must be
removed from older files.

Older versions kept the file at `~/.config/cortexkit/broca/broca.jsonc`. The Model Runner no
longer reads that file or copies it, and never changes a settings file itself. Move any settings
you still want into the file above yourself, in the shapes this page describes.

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

### `/chatgpt_force_https`

Sends ChatGPT requests over HTTPS instead of the WebSocket the Model Runner normally keeps open.
Use it when the WebSocket connection has trouble.

- Default: off
- Takes effect: at once

### `/backup_classes`

The identifiers for the kinds of chats kept for backup, which Backup and Restore backs up. Once
a chat has a kind, it keeps it. Changing the list doesn't move existing chats. Short-lived chats
are never kept for backup, even when their kind is listed. Imported chats are kept for backup
whatever this list says. Each identifier is 1 to 32 lowercase letters, digits, `_` or `-`.

- Default: `head`
- Takes effect: restart

### `/private_content_providers`

The provider ids that may receive private content from the one-off model tools without asking.
The local provider ids `ollama`, `llama-cpp` and `local` are always allowed. Other providers
need an approval (see [What it asks approval for](#what-it-asks-approval-for)), or, for a flow,
a place in its approved version. Up to 16 provider ids.

- Default: `anthropic`, `anthropic-platform`
- Takes effect: restart

### `/session_storage`

How new sessions are stored. For new encrypted data, the Model Runner uses the lowest-numbered
key it can read from the vault. Stored sessions keep the keys they were written with.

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

### `/harness_switch`

Model Runner accepts `true` or `false` in older settings files. Neither value changes which
chats can switch programs. You can remove this setting.

### `/max_same_account_wait`

How long a run may wait for its own account's usage limit to reset, instead of moving on.
Waiting on the same account keeps the provider's prompt cache useful, and a run never waits
past the point where that cache expires. Set a whole number of minutes from 0 through 60:

- `0`: never wait; switch accounts immediately.
- `60`: wait as long as the prompt cache lasts.

Older values such as `"max"` or `{"kind":"minutes","minutes":N}` are no longer converted:
they are refused, naming `max_same_account_wait`. Set an integer from 0 through 60 instead.

- Default: 15 minutes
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

### `/anthropic_fallbacks`

What happens when an Anthropic model refuses a turn, chosen with
[`/anthropic_fallbacks/mode`](#/anthropic_fallbacks/mode). Earlier versions had two other
switches here, `server_side` and `refusal_resend`. The Model Runner no longer accepts them: a
file that still sets either is refused, so remove it and set `mode` instead.

### `/anthropic_fallbacks/mode`

Who retries a refused turn:

- `client`: the Model Runner sends the refused turn again to a fallback model, chosen from a
  built-in list by the kind of refusal. For a while after that, the following requests also go
  to the fallback model. Once the conversation has been idle longer than its prompt cache
  lasts, requests go back to the model you asked for.
- `server`: Anthropic hands the refused turn to another model itself, where the Model Catalog
  says the model supports it, on Anthropic sign-in routes.
- `off`: nobody retries it, and the refusal stands.

- Default: `client`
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

Kimi on Moonshot's paid API (`api.moonshot.ai` and `api.moonshot.cn`) always uses 1 hour for a
`long` cache, as Kimi's documentation describes it. A run that asks for a `short` cache, or for
none in particular, gets that API's default of 5 minutes. A `/cache/provider_ttl` entry doesn't
change that hour. The Kimi coding plan ignores the setting, and providers that only resell a Kimi
model keep their own caching.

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

### `/context_management`

There is nothing to choose here yet: leave everything under this heading at `none`. Long chats are
summarized by Context and Memory Manager, which has settings of its own.

These settings are for sessions that Context and Memory Manager doesn't look after. A session's
first run fixes the choice, and changing the settings never changes a session that already has one.

### `/context_management/default`

The choice for every project not listed in
[`/context_management/projects`](#/context_management/projects). Pick a form with
[`/context_management/default/kind`](#/context_management/default/kind).

- Default: `none`
- Takes effect: restart

### `/context_management/default/kind`

Which form the default takes:

- `none`: a run that fills the model's context window ends with an error.
- `compaction` and `transform`: not available. The Model Runner doesn't become ready with one of
  them set.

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

Releases also ship `broca-session`, a command-line client for looking at and managing the stored
sessions. You don't need it in everyday use. Run it in a terminal on the computer where CortexKit
runs. It talks to the Model Runner through the CortexKit service, so it needs the service's
connection file, and the options come before the command. On macOS and Linux:

```sh
broca-session --subc ~/.local/share/cortexkit/run/subc-connection.json memory
```

For one session, add its project folder and its name with `--project-root` and `--session`, and
`--harness` if the session uses a harness other than `broca`. Use the `broca-session` from the
same release as your Model Runner; `broca-session --version` shows its version.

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

`ck doctor` checks the Model Runner's settings file, data folder, databases, disk space and model
list, and says what to do about each problem it finds. For its state right now, run:

```sh
ck health broca --verbose
```

**It reports "degraded" right after it starts.** When the CortexKit service manages settings,
the Model Runner waits for usable settings before it serves sessions. Until then, health says
what it is waiting for, and session calls are asked to retry.

**No chat works after I edited the settings file.** The file has a mistake, often a missing comma
or quotation mark. `ck health broca` names the file, and the setting if only one is wrong. Chats
go on as soon as the file is right; you don't have to restart anything.

**It says that Model Runner replaced a damaged database.** Your chats aren't kept in those databases.
`ck doctor` says what was lost. Model Runner keeps the old file in its data folder. Health stops
reporting the replacement on the first startup more than 24 hours later.

**It refuses decision requests with `store_damaged`.** Model Runner keeps the damaged decision
database, `system-one.db`, in its data folder. Repair it or move it with any `system-one.db-wal`,
`system-one.db-shm` and `system-one.db-journal` files, then restart Model Runner. Chats and other
requests that do not need that database still work.

**A settings change didn't take effect.** Most settings apply only the next time the Model
Runner starts with the new settings. Health can list settings waiting for a restart, but not for
every change.

**Edits to the settings file do nothing.** Edit the file the Model Runner reads. By default
that is `~/.config/cortexkit/broca.jsonc` (or its `$XDG_CONFIG_HOME` equivalent). The older
`~/.config/cortexkit/broca/broca.jsonc` is not read at all.

**It won't start or won't become ready.**

- A setting is invalid. The error or health details name the setting or the section. Fix it in
  the Settings screen or in the file.
- [`/context_management/default/kind`](#/context_management/default/kind) or a project's kind
  is `compaction` or `transform`. Only `none` works today.
- Another `ck-broca` is already using the same data folder. Only one may run per folder.

**Sessions refuse to open with `key_unavailable`.** Check that the vault is reachable and that
the Model Runner can read a correct, usable storage key. Storage keys are vault records named
`opaque:broca-deployment:<id>`. The Model Runner retries key loads without a restart. Turning
[`/session_storage/encryption`](#/session_storage/encryption) off changes only new sessions;
existing encrypted sessions still need their keys.

**A run fails because of a login.** Run `broca-session credential-audit` to see which logins the
vault lists for the Model Runner, and compare the list with the login the failed run names.

**A chat says "Waiting for the network."** Your message couldn't reach the AI provider. What
happens next depends on whether this computer has a connection at all:

- *There is no connection.* The chat waits for as long as it takes and goes on by itself within
  about 15 seconds of the connection coming back. Messages you send meanwhile wait behind it, in
  their order. Nothing is lost, also when the computer or the Model Runner restarts meanwhile. You
  can stop the turn and take waiting messages back as usual.
- *Only this provider can't be reached.* The Model Runner tries again for 30 minutes and then ends
  the turn with an error. The time without any connection doesn't count.

To tell the two apart, the Model Runner opens a connection to the provider and to
`models.cortexkit.io`, where every installation gets its model list, and closes it again without
sending anything. When a proxy is set, it asks the proxy instead of the provider. It doesn't do
this for a model on your own computer or network. Those turns end after 30 minutes. So do one-off
calls such as `llm_complete`, because the program that made the call is waiting for it.

**An error names "the proxy that is set on this computer".** The connection failed at the
[proxy](#behind-a-proxy), before anything reached the AI provider. The error says which proxy and
has one of three codes:

- `proxy_unreachable`: the proxy doesn't answer, takes too long, or its address can't be used. The
  Model Runner has tried for 30 minutes. If you are no longer in the network the proxy belongs to,
  for example at home with a company laptop, connect to that network or take the proxy out of the
  computer's network settings or the variable. Otherwise check the address there.
- `proxy_wants_sign_in`: the proxy wants a name and password, and there are none or they are wrong.
  Put them into `HTTPS_PROXY` as shown under [Behind a proxy](#behind-a-proxy), or ask whoever runs
  the network. The turn ends after two minutes, and later turns end at once until it works.
- `proxy_refused`: the proxy doesn't let you connect to this provider, or can't reach it itself.
  Ask whoever runs the network to allow the address that the error names. The turn ends after two
  minutes, or after 30 when the provider has answered since the Model Runner started, because the
  company's own line may be down.

Your message stays in the chat. Send it again once the proxy works.

**A message waits and nothing happens.** A message in the queue also waits when the Credential
Vault, AI Model Routing or the model list can't answer for a moment. The Model Runner tries again
by itself, at least once a minute. If the helper stays away for ten minutes while the computer has
a connection, the message ends with an error that says why. For a Credential Vault that is just
restarting, it's five minutes, also when Model Runner restarts in between. The message's
status says what it waits for. If the vault isn't back by then, the message ends as not delivered.
It never ran, so you can send it again. `ck health` shows which module has a problem.

**ChatGPT runs keep losing their connection.** Turn on
[`/chatgpt_force_https`](#/chatgpt_force_https) on its own. It takes effect without a restart.

**A restored session is missing files.** Run `broca-session restore-from-backup` for that
session, or with `--all` to check every stored session. If the backup missed only the format
marker for a saved spending request, the command restores the marker and keeps the full chat.
It cannot repair every kind of damage. Encrypted chats that come back from a backup can only be
read with the storage key from the old computer's vault.

## For developers

- [Requests and answers](https://github.com/cortexkit/broca/blob/master/docs/module-surface.md) of the Model Runner, for other modules.
- [Persistent reasoning](https://github.com/cortexkit/broca/blob/master/docs/persistent-reasoning.md): how a run that takes up to a day works.
- [Block order](https://github.com/cortexkit/broca/blob/master/docs/block-order.md): how an app shows each part of a reply in its final place.
- [One-off model calls](https://github.com/cortexkit/broca/blob/master/docs/system-one.md) (`llm_classify`, `llm_complete`, `llm_extract`).
