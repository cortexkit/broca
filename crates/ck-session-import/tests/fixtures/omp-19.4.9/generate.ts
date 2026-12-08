// Run with Bun, with the exact upstream package installed. See README.md.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { copyFile, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import path from "node:path";

const root = import.meta.dir;
const input = await Bun.file(path.join(root, "inputs.json")).json();
const mutations = await Bun.file(path.join(root, "mutations.json")).json();
const scratch = await mkdtemp(path.resolve(process.argv[2] ?? "target/scratch", "omp-fixtures-"));
const home = path.join(scratch, "home");
const agent = path.join(home, ".omp", "agent");
const blobs = path.join(agent, "blobs");
const outBlobs = path.join(root, "blobs");
const journals = path.join(root, "sessions", "fixture");
await mkdir(path.join(agent, "sessions"), { recursive: true });
await mkdir(outBlobs, { recursive: true });
await mkdir(journals, { recursive: true });
Object.assign(process.env, { HOME: home, XDG_DATA_HOME: path.join(home, ".local", "share"), PI_CODING_AGENT_DIR: agent });
for (const key of ["OMP_PROFILE", "PI_PROFILE", "PI_CODING_AGENT_SESSION_DIR", "PI_CONFIG_DIR"]) delete process.env[key];

const { SessionManager } = await import("@oh-my-pi/pi-coding-agent/session/session-manager");
const { BlobStore } = await import("@oh-my-pi/pi-coding-agent/session/blob-store");
const { serializeTitleSlot } = await import("@oh-my-pi/pi-coding-agent/session/session-title-slot");
const { getBlobsDir } = await import("@oh-my-pi/pi-utils/dirs");
assert.equal(getBlobsDir(), blobs);
const packagePath = new URL("../../package.json", import.meta.resolve("@oh-my-pi/pi-coding-agent/session/session-manager"));
assert.equal((await Bun.file(packagePath).json()).version, input.version);

let counter = 0;
const syntheticId = (n: number) => `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`;
const iso = (index: number) => new Date(input.baseTime + index * 1000).toISOString();
// Match the stable fixture coordinates for the upstream in-memory v1 migration.
Object.defineProperty(crypto, "randomUUID", { value: () => syntheticId(++counter) });
const store = new BlobStore(blobs);
const pixel = Buffer.from(input.png, "base64");
const photo = store.putSync(pixel);
await copyFile(photo.path, path.join(outBlobs, photo.hash));

const txt = (text: string) => ({ type: "text", text });
const img = (data: string) => ({ type: "image", mimeType: "image/png", data });
const user = (content: any) => ({ role: "user", content, timestamp: input.baseTime });
const assistant = (content: any[], stopReason = "stop", extra = {}) => ({
  role: "assistant", content, stopReason, model: "synthetic-model", provider: "synthetic", api: "openai-completions",
  usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
  timestamp: input.baseTime, ...extra,
});
const call = (id: string) => ({ type: "toolCall", id, name: "synthetic_tool", arguments: { sample: 1 }, thoughtSignature: "synthetic-call-signature" });
const result = (toolCallId: string, content = [txt("synthetic result")]) => ({ role: "toolResult", toolCallId, toolName: "synthetic_tool", isError: false, content, timestamp: input.baseTime });
const say = (m: any, text: string) => m.appendMessage(user(text));
const answer = (m: any, text: string) => m.appendMessage(assistant([txt(text)]));
const compact = (m: any, head: string | undefined, options = {}) => m.appendCompaction("Synthetic context summary.", undefined, head, 100, options);
const jsonl = (rows: any[]) => rows.map(row => JSON.stringify(row) + "\n").join("");
const recordings: Record<string, unknown> = {};
let sessionNumber = 100;

async function fixture(name: string, write: (m: any) => void, mutate?: (rows: any[]) => void, options: { record?: boolean; childOf?: string } = {}) {
  const nativeDir = path.join(agent, "sessions", name);
  await mkdir(nativeDir, { recursive: true });
  counter = 0;
  const m = SessionManager.create(scratch, nativeDir, undefined, { sessionId: syntheticId(++sessionNumber) });
  write(m);
  await m.flush();
  const nativePath = m.getSessionFile();
  assert(nativePath, name);
  const rawRows = (await readFile(nativePath, "utf8")).trimEnd().split("\n").map(line => JSON.parse(line));
  await m.close();
  const [slot, header, ...body] = rawRows;
  assert.equal(slot.type, "title");
  Object.assign(header, { cwd: input.cwd, timestamp: iso(0) });
  const rows = [header, ...body];
  for (const [i, row] of body.entries()) {
    row.timestamp = iso(i + 1);
    row.runtime = { version: input.version };
    if (row.message) row.message.timestamp = Date.parse(row.timestamp);
  }
  if (options.childOf) {
    header.parentSession = `/synthetic/agent/sessions/fixture/${options.childOf}.jsonl`;
    header.forkTrigger = "task";
  }
  mutate?.(rows);
  let content = (name === "09a-v1" ? "" : serializeTitleSlot({ title: slot.title, source: slot.source, updatedAt: iso(0) })) + jsonl(rows);
  if (name === "refuse-header") content = serializeTitleSlot({ updatedAt: iso(0) }) + "{bad header\n" + jsonl(body);
  if (name === "10-truncated") {
    const lines = content.split("\n");
    lines.splice(3, 0, "{bad body");
    content = lines.join("\n") + '{"type":"message","id":';
  }
  const file = path.join(journals, options.childOf ?? "", `${name}.jsonl`);
  await mkdir(path.dirname(file), { recursive: true });
  await writeFile(file, content);
  if (options.record === false || options.childOf) return;

  // Use only the reopened manager's repaired leaf, not sdk.ts or convertToLlm.
  counter = 0;
  const reopened = await SessionManager.open(file, path.dirname(file), undefined, {
    initialCwd: scratch, suppressBreadcrumb: true, throwIfMissing: true,
  });
  const context = reopened.buildSessionContext();
  const branch = reopened.getBranch();
  const origins = context.messages.map(message => {
    const position = branch.findIndex(entry => {
      const time = entry.type === "message" ? entry.message.timestamp : Date.parse(entry.timestamp);
      return time === message.timestamp;
    });
    assert(position >= 0, `${name}: unmapped builder message ${message.role}`);
    return { id: branch[position].id, position: position + 1 };
  });
  recordings[name] = { origins, context };
  // Closing a migrated file may rewrite it; keep the exact original input for Rust.
  await reopened.close();
  await writeFile(file, content);
}

await fixture("01-compaction", m => {
  const prefix = say(m, "This prefix is summarized.");
  answer(m, "Abandoned answer.");
  m.branch(prefix);
  const kept = m.appendMessage(user([txt("Kept image"), img(photo.ref)]));
  answer(m, "Kept answer.");
  compact(m, kept);
  say(m, "After the compaction.");
  m.appendMessageToBranch(user("Another abandoned leaf."), prefix);
}, rows => {
  rows[2].message.content.push({ type: "futureBlock" }, img(`blob:sha256:${input.frameMissing}`));
  rows[2].timestamp = iso(25);
  rows[2].message.timestamp = Date.parse(rows[2].timestamp);
  rows.at(-1).runtime.version = "0.0.0-synthetic";
});

await fixture("02-compaction-then-clear", m => {
  const first = say(m, "Before clear.");
  answer(m, "Old answer.");
  compact(m, first);
  m.appendResetBoundary();
  say(m, "After clear.");
  answer(m, "New answer.");
}, rows => { rows[1].type = "futureEntry"; });

await fixture("03-clear-then-compaction", m => {
  say(m, "Old request.");
  answer(m, "Old answer.");
  m.appendResetBoundary();
  say(m, "Summarized request.");
  const kept = say(m, "Kept request.");
  answer(m, "Kept answer.");
  compact(m, kept);
  say(m, "After both boundaries.");
});

const frame = (data: string) => ({ ...img(data), cols: 2, rows: 2, chars: 4, variant: "synthetic" });
await fixture("04a-snapcompact-text", m => {
  say(m, "This was the earlier user instruction.");
  answer(m, "Archived answer.");
  compact(m, "", { method: "snapcompact", preserveData: { snapcompact: {
    frames: [frame(photo.ref), frame(`blob:sha256:${input.frameMissing}`)],
    textHead: "Older archive edge█Second line", textTail: "Newer archive edge", totalChars: 42, truncatedChars: 4,
  } } });
  say(m, "After the archive.");
}, rows => { rows[3].preserveData.snapcompact.frames.push({ type: "futureBlock" }); });
await fixture("04b-snapcompact-plain", m => {
  const kept = say(m, "This remains in the kept tail.");
  answer(m, "Kept answer.");
  compact(m, kept, { method: "snapcompact" });
  say(m, "After the summary-only archive.");
});
await fixture("04c-snapcompact-budget", m => {
  say(m, "Read the rendered edges even when images exceed the budget.");
  answer(m, "Synthetic image archive follows.");
  const { variant, ...legacyFrame } = frame(photo.ref);
  assert.equal(variant, "synthetic");
  compact(m, "", { method: "snapcompact", preserveData: { snapcompact: {
    frames: Array.from({ length: 16 }, () => legacyFrame),
    textHead: "Older ![pixel](DATA:image/png;BASE64,eA==) edge", textTail: "Newer archive edge", totalChars: 42, truncatedChars: 4,
  } } });
  say(m, "After the budget notice.");
});

const missingKept = (m: any) => {
  say(m, "Unretained request.");
  answer(m, "Unretained answer.");
  compact(m, "bad-kept-id");
  say(m, "After the empty kept region.");
};
await fixture("05a-missing-kept", missingKept, rows => { delete rows[3].firstKeptEntryId; });
await fixture("05b-invalid-kept", missingKept);

await fixture("06-null-leaf", m => {
  const root = say(m, "Never replay this message.");
  answer(m, "Never replay this answer.");
  m.resetLeaf();
  m.appendMessageToBranch(user("Late append."), root);
});
await fixture("06-dangling-leaf", m => {
  const root = say(m, "Replay the newest self-selecting path.");
  answer(m, "Keep this answer, not the late row.");
  m.appendMessageToBranch(user("Late append."), root);
}, rows => { rows.at(-1).activeLeafId = "missing-leaf"; });

await fixture("07-cleanup", m => {
  say(m, "Exercise cleanup.");
  m.appendMessage(assistant([txt("Retain this text."), call("never-answered"), call("answered"), { type: "thinking", thinking: "Plain reasoning", thinkingSignature: "synthetic-signature" }], "toolUse"));
  m.appendMessage(result("answered", [txt("first"), img(photo.ref), txt("last")]));
  m.appendMessage(assistant([call("nothing-left")]));
  m.appendMessage(assistant([txt("Drop this aborted turn."), call("partial")], "aborted"));
  m.appendMessage(result("partial"));
  m.appendMessage(assistant([txt("Drop this failed turn.")], "error"));
  m.appendMessage(assistant([txt("   ")], "error"));
  m.appendMessage(assistant([txt("Drop this retry recovery.")], "stop", { retryRecovery: { synthetic: true } }));
  m.appendMessage(assistant([txt("Kept interrupted turn."), { type: "thinking", thinking: "Interrupted reasoning" }], "aborted"));
  m.appendCustomMessageEntry("interrupted-thinking", "Continuity note.", false);
  m.appendCustomMessageEntry("visible-custom", [txt("Custom first."), txt("Custom last.")], true);
  m.appendMessage({ role: "fileMention", timestamp: input.baseTime, files: [
    { path: "synthetic.txt", content: "File mention text." }, { path: "synthetic.png", image: img(photo.ref) },
  ] });
  m.appendMessage({ role: "bashExecution", command: "printf synthetic", output: "synthetic", exitCode: 2, timestamp: input.baseTime,
    meta: { truncation: { direction: "tail", truncatedBy: "bytes", totalLines: 5, totalBytes: 80, outputLines: 1, outputBytes: 9, shownRange: { start: 5, end: 5 }, artifactId: "42" } },
  });
  m.appendMessage({ role: "pythonExecution", code: "print('synthetic')", output: "synthetic", cancelled: true, timestamp: input.baseTime });
  m.branchWithSummary(m.getLeafId(), "Visible branch summary.");
  m.branchWithSummary(m.getLeafId(), "This summary duplicates the rewind report.");
  m.appendCustomMessageEntry("rewind-report", "Leave out the excluded rewind report.", false, undefined, "agent", undefined, true);
  m.appendCustomMessageEntry("plan-mode-context", "Do not replay plan context.", true, undefined, "agent", undefined, true);
  m.appendCustomEntry("experimental_context_notes", { version: 1, text: "Notebook only." });
  answer(m, "After cleanup.");
});

await fixture("08-dropped", m => {
  m.appendMessage({ role: "developer", content: [txt("Drop developer instructions.")], timestamp: input.baseTime });
  m.appendMessage({ ...user("Use the stored text."), richText: [{ type: "text", text: "Do not expand rich text." }] });
  m.appendMessage(assistant([{ type: "redactedThinking", data: "encrypted" }]));
  m.appendMessage(assistant([
    { type: "redactedThinking", data: "opaque" },
    { type: "fallback", from: { model: "synthetic" }, to: { model: "synthetic-secondary" } },
    { type: "thinking", thinking: "Kept thought", thinkingSignature: "synthetic-signature" },
    { ...txt("Kept text"), textSignature: "synthetic-text-signature" },
  ]));
});

const legacy = (m: any) => {
  say(m, "Older prompt.");
  answer(m, "Older answer.");
  const kept = m.appendMessage({ role: "custom", customType: "legacy-hook", content: "Kept custom turn.", display: true, timestamp: input.baseTime });
  answer(m, "Older kept answer.");
  compact(m, kept);
  say(m, "Older post-compaction prompt.");
};
const unindex = (rows: any[]) => {
  for (const row of rows.slice(1)) {
    if (row.type === "compaction") {
      row.firstKeptEntryIndex = 3;
      delete row.firstKeptEntryId;
    }
    delete row.id;
    delete row.parentId;
  }
};
const hookRole = (rows: any[]) => { rows[3].message.role = "hookMessage"; };
await fixture("09a-v1", legacy, rows => { rows[0].version = 1; hookRole(rows); unindex(rows); });
await fixture("09b-v2", legacy, rows => { rows[0].version = 2; hookRole(rows); });
await fixture("09c-unindexed", legacy, unindex);

await fixture("10-truncated", m => {
  say(m, "The first complete record.");
  answer(m, "Keep the next valid record.");
  m.appendCustomMessageEntry("eval-state-context", "Startup eval snapshot.", false, undefined, "agent", undefined, true);
  m.appendMessage({ role: "custom", customType: "eval-state-context", content: "Compaction eval snapshot.", excludeFromContext: true, display: false, timestamp: input.baseTime });
  m.appendCustomEntry("session_exit", {});
}, rows => { rows[0].title = "Empty slot clears this title"; });

const refusal = { record: false };
const leaf = (m: any) => { say(m, "Refusal test prompt."); answer(m, "Refusal test reply."); };
await fixture("refuse-block", leaf, rows => { rows.at(-1).message.content = [{ type: "futureBlock" }]; }, refusal);
await fixture("refuse-entry", leaf, rows => { rows.at(-1).type = "futureEntry"; }, refusal);
await fixture("refuse-role", leaf, rows => { rows.at(-1).message.role = "futureRole"; }, refusal);
await fixture("refuse-cycle", leaf, rows => { rows.at(-1).parentId = rows.at(-1).id; }, refusal);
await fixture("refuse-header", leaf, undefined, refusal);
const imageLeaf = (data: string) => (m: any) => { leaf(m); m.appendMessage(user([img(data)])); };
const missing = store.putSync(Buffer.concat([pixel, Buffer.from("synthetic missing fixture blob")]));
await fixture("refuse-blob-missing", imageLeaf(missing.ref), undefined, refusal);
await rm(missing.path);
await fixture("refuse-blob-malformed", imageLeaf("blob:sha256:not-a-digest"), undefined, refusal);
await fixture("refuse-blob-outside", imageLeaf(`blob:sha256:${input.emptyBlob}`), undefined, refusal);
await fixture("task-child", leaf, undefined, { childOf: "01-compaction" });
await fixture("fork", leaf, rows => { rows[0].parentSession = "/synthetic/agent/sessions/fixture/01-compaction.jsonl"; }, refusal);
await writeFile(path.join(root, "outside.png"), pixel);
await copyFile(path.join(journals, "fork.jsonl"), path.join(root, "outside.jsonl"));
for (const [file, target] of [
  [path.join(outBlobs, input.emptyBlob), "../outside.png"],
  [path.join(journals, "alias-child.jsonl"), "01-compaction/task-child.jsonl"],
  [path.join(journals, "alias-outside.jsonl"), "../../outside.jsonl"],
]) {
  await rm(file, { force: true });
  await symlink(target, file);
}

assert(mutations["10-truncated"] && mutations.all);
await writeFile(path.join(root, "builder.json"), JSON.stringify(recordings, null, 2) + "\n");
const hash = createHash("sha256");
const names = ["generate.ts", "inputs.json", "mutations.json"];
for (const name of names) hash.update(await readFile(path.join(root, name)));
await writeFile(path.join(root, "INPUT_SHA256"), hash.digest("hex") + "\n");
await rm(scratch, { recursive: true, force: true });
