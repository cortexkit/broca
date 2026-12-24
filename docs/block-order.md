# Block order

How an app that follows a chat learns the place of each block of a reply before its words.

The Model Runner declares the capability group `block_order` in `role.describe`. A
`session.subscribe` with `block_order: true` then gets a `block_started` announcement for each
block of an assistant message before the block's words, at the position the stored message will
hold it, and each delta and live `tool_started` of that message carries the block's `order`.

The display has two lanes. A subscriber that doesn't opt in reads the plain lane: byte for byte
the frames it got before announcements existed, published as before, with no announcement, no
held words and no reset of the ordered lane's own. A subscriber that opts in reads the ordered
lane. Its display events and control events reach it in the order they were published: before
the Model Runner stores a message or ends a run, every display event of it is published, so a
message's `message_finished` and the run's end never come before an announcement or word of that
message. A step's words stream live before its `message_started`, which the Model Runner sends
with `message_finished` when it stores the message. A subscriber that opts in while the session's
live state is being loaded starts once it is loaded. One that falls behind on the ordered lane
drops what it holds and gets one recovery, which goes out after the control events published
before it: a `display_gap`, a `display_reset`, and the announcements and words of every message
not finished yet. A message that finished meanwhile gets its `message_finished` and is not
announced again. A message that isn't ordered is sent once, on the plain lane, and
the ordered lane gets each of its events as it is sent. The ordered lane keeps, per unfinished
message, up to 1,024 announcements and 1,024 parts and 1 MiB, announcements included; when it
can't hold an announcement, the message's later blocks aren't streamed on the ordered lane until
its next reset or its stored row. The ordered lane's ring and live state add memory per
streaming session about equal to the plain lane's.

- **Which messages are ordered.** The wire family decides: Anthropic Messages, OpenAI Responses,
  ChatGPT Responses, Gemini, Code Assist and Bedrock Converse messages are ordered. OpenAI Chat
  messages (including compatible providers) are ordered only when their run's frozen render
  config has `arrival_order: true`. In that case the joined text and reasoning are stored in
  the order each first appeared, with calls at the end in discovery order. Otherwise Chat
  stores reasoning first and does not announce blocks. The decision survives a restart.
- **Every block is announced**, including blocks that stream nothing: hidden or encrypted
  reasoning, a call whose arguments come whole, a provider item. A block that starts before an
  earlier one is announced waits, with its words, until the earlier one is.
- **Corrections.** When what was announced doesn't match the message as it is stored, kind, call
  id and tool name each (a block the provider dropped, moved, renamed, named only at its end, or
  started below one already announced; a retry that withdrew an answer it then kept; a
  continuation stored after an earlier answer), the ordered lane alone is reset and gets the
  message again as it will be stored, before it is stored. A retry that continues an answer an
  earlier attempt showed announces its own blocks after that answer's; any other new attempt of
  a step starts with a reset of the ordered lane, so no order is announced twice.
- **Reasoning kinds.** A block is announced with the kind its stored part has in the display
  row. An OpenAI Responses or ChatGPT Responses reasoning item is announced `reasoning` by its
  first summary words, or when it completes if it has a summary; one that completes with no
  summary is announced `other`. Anthropic redacted thinking, a Gemini thought signature with no
  thought text and Bedrock redacted reasoning are stored opaque and announced `other`.
- **Display rows of Responses reasoning.** `session.history` in display form shows a Responses
  or ChatGPT Responses reasoning item that has a readable summary as a `reasoning` part holding
  the summary, as llm-runner's shared projections do. Earlier releases showed it as an `other`
  (`redacted_reasoning`) part, and this applies to sessions stored before this release too. An
  item with no summary is still an `other` part.
- **Attach.** A live attach while a message streams gets the blocks announced so far right after
  its `display_reset`, before any delta.
- **Reads.** `session.read` with `include_display_facts` serves `part_orders` on each ordered
  assistant entry: each stored part's order is its stored position. The run's frozen config
  decides which entries are ordered. Entries stored before block announcements existed in the
  always-ordered families read with their stored positions too, though nothing announced them. An
  entry whose run has no start in the history (an import's seeded messages) or whose run config
  can't be read gets no `part_orders`, and the read goes on.
- **Not covered.** The Model Runner never resets a message it has already stored, so it never
  announces a stored message again.
- **Replayed calls.** A `tool_started` replayed from a cursor carries the same `order` the live
  one did, the call's stored position, though the replay doesn't announce that finished step's
  blocks again; a reader places such a call by the stored `part_orders`.
