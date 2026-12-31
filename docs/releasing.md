# Publishing broca

A deploy tag is not a public release. The internal deploy lane (`scripts/deploy.sh`,
`scripts/train-push.sh`, and `scripts/tag-when-green.sh`) stages/places local binaries,
lands changes, and tags green deploys. It does not publish installer assets. The
public lane releases only a chosen version, from its existing deploy tag, and does
not place or restart broca, bump versions, land commits, or create or move tags.
Pushing a tag does not start the `Release` workflow.

`scripts/deploy.sh` puts the staged commit on an origin branch before placement and
attempts to write the development record for the installed binary before restart. After
live acceptance it starts a detached worker that waits for green CI before publishing
the deploy tag, unless `--no-publish` is set. A `--features` build is never pushed.

## Push checks on trains and master

Three workflows test a release commit on `train/**` before it goes on `master`: `CI`
(`ci.yml`), `Windows native release suites` (`native-release-windows.yml`) and
`Oldest macOS` (`oldest-macos.yml`). The push to `master` starts them again for the same
commit. So that nothing is tested twice, each of them first runs the job
`already_tested` (`already-tested.yml`), and no other job runs when it answers `true`.

- **Only a push to `master` can skip.** Trains, pull requests, schedules, manual starts and
  calls from other workflows always test.
- **What counts as proof:** an earlier push run of the same workflow file on exactly this
  commit, in which every job other than `already_tested` ran and passed. A run that skipped
  its jobs is therefore never proof for another one.
- **When in doubt, test.** If GitHub can't be asked, or answers something unexpected, all
  jobs run.
- `Test (ubuntu)` and `Test (windows)`, which sum up the other jobs, pass with skipped jobs
  only when `already_tested` answered `true` and all of them were skipped.
- `scripts/ci-status.sh --require-job` accepts a skipped job only in such a run, and only
  when another run of that workflow passed the job on the same commit.

## Prepare and release a version

1. From the second public release on, commit a nonempty
   `.cortexkit/release-notes/vX.Y.Z.md` at the version to be released. It holds only
   the Markdown lines (such as bullets) for the `What's new` section of the GitHub
   release text, not the whole text. Drafts and prereleases don't count as published:
   until a non-draft, non-prerelease release exists, the next one is still the first
   public release. For that first public release the file must not exist —
   `scripts/release.sh` and the workflow refuse one. From the second release on,
   `scripts/release.sh` and the workflow refuse a missing, uncommitted, or empty file
   before any draft is made.

2. Set `release-manifest.json`'s `requires_core` to the first compatible public
   core version (`X.Y.Z`, no `v`), and `SUBC_REV` in `scripts/ci-fixture-revisions.conf`
   to that version's commit, so that CI tests against the oldest core a release allows.
   The checked-in placeholder is not a version and
   both the script and the workflow refuse it. Land the notes and manifest **before**
   the chosen version is tagged by the internal lane; never retag a prior deploy.
   Keep `docs/module/broca.md` current at that commit too: the release attaches it as
   the documentation site's page, its heading and first sentence supply the release
   title and opening sentence, and a missing or empty page refuses the release.
3. On native macOS or Linux with Git, an authenticated upstream `gh` that can read
   drafts and dispatch Actions, Python 3.11+, curl, Rust and cargo-nextest, check out
   clean `master` at the same commit as `origin/master`. Both the workspace version
   and the existing remote `vX.Y.Z` tag must identify that commit. `CI`, `Windows native
   release suites` and `Oldest macOS` must have passed on a push of that exact commit,
   including both Windows jobs and all four Mac jobs. Passing them on a
   `train/...` push run satisfies this when the later `master` push run skips them
   for that proven pass (see [Push checks on trains and master](#push-checks-on-trains-and-master)).
4. Start a [rehearsal](#rehearsal) of that commit, put its twelve packages and their checksums
   in a folder, and write the run's number to `build-run.txt` beside them. Install and test
   **those files**. They are what gets published: the release builds nothing.
5. Run `scripts/release.sh X.Y.Z FOLDER --dry-run`, then `scripts/release.sh X.Y.Z FOLDER`
   to publish. The version must be newer than any published version, with no existing GitHub
   release (even a draft) for that tag.

The preflight downloads the host `ck-subc` ZIP and its SHA-256 sidecar from the oldest public
`cortexkit/subconscious` release `subc-core-vX.Y.Z` that `requires_core` allows: not every core
version becomes a public release. Without one, publish the core first. It verifies the ZIP
before extracting `ck-subc`, checks each binary separately in Cargo's normal
dependency graph, and runs the real-daemon launch, shutdown seal and respawn tests
with `SUBC_CORE_BIN` set to that exact copy and `BROCA_REQUIRE_SUBC=1`.
It also checks that the folder's packages match their checksums and come from a successful
rehearsal of this very commit.
The dry run performs these checks but does not dispatch Actions or write a release.
Use the script rather than dispatching in the UI, which would skip those real-daemon tests.

The script dispatches `Release` at the existing tag, polls for GitHub's completed
result, and then confirms `components.broca.version` and
`components.broca.requires_core` in <https://cortexkit.io/releases/v1/index.json>.
An index timeout after a successful workflow means the release may already be public.
Do not move its tag or cut another release to work around an index delay.

To try the workflow before a release day, dispatch `Release` at the tag without `publish`:

```sh
gh workflow run release.yml --ref vX.Y.Z -f version=X.Y.Z -f build_run=RUN \
  -f packages="$(python3 scripts/release/release.py packages FOLDER)"
```

It does everything that a release does, up to making the draft public: it creates the draft,
uploads the packages, downloads and compares them, and checks the draft's text. Then it
deletes the draft. A docs page that isn't public yet is reported and doesn't end the trial. If
the trial fails after the draft was made, delete the draft by hand; a release refuses to start
while one exists.

## Data format numbers

`release-manifest.json` also tells `ck` which data formats the release reads. `ck` compares the
numbers with those of the installed release. A test fails when a number does not match the code.

- **`stores`** holds one schema number for each of the four SQLite databases. Raise it when the
  tables or indexes of that database change, or when an older release could misread what the new
  one writes there. The number is a constant beside the schema. Raise it once per public release,
  however many changes that release has. `ck` then copies the database before the upgrade, and
  `ck upgrade --undo` puts the copy back.
- **`formats.sessions`** is the number of names in `FORMAT_FEATURES` in
  `crates/broca-records/src/floor.rs`. Raise it by one for each name you add to the end of that
  list. Never lower it. `ck upgrade --undo` refuses a release whose number is lower than the one
  in the state root's `format-floor.json`.

A format inside one of the four databases is covered by that database's schema number, never by a
new name in the list: undo puts the database back but not `format-floor.json`, so a floor for it
would block a release that can read the copy. `usage-facts/v1` is older than this rule and does no
harm, because every public release knows it.

## Rehearsal

Once the rehearsal workflow is on the default branch, run
`gh workflow run release-rehearsal.yml --ref <branch> -f version=X.Y.Z` against a
branch with the workflow and the matching crate version. It needs no release tag
or passing push-triggered CI run. It makes the packages that a release then publishes:
the builds, their version smoke tests and the packaging, with five macOS secrets. Apple receives both
Developer ID-signed macOS builds for notarization: `Model Runner.app` gets a stapled
ticket, and `broca-session` gets a ticket Gatekeeper can look up online. Download
the two ZIPs and their SHA-256 sidecars for each platform from the run's
`release-<platform>` Actions artifacts. It also writes the release title and text
with the same pinned `release-text` action and inputs as the release workflow (same
`first-version` rule from earlier public releases, and `check-docs` off so it never
opens the docs address). The title and text are printed in the job log and uploaded
as the `release-text` run artifact (`title.txt` and `text.md`). The rehearsal creates
no draft and publishes nothing to GitHub Releases.

## What is published

For each of `darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`, `windows-x64`, and
`windows-arm64`, the release has `ck-broca-<os>-<arch>.zip` and
`broca-session-<os>-<arch>.zip`. Each archive has a sibling `.zip.sha256` in
`shasum -a 256` format. Except for the two Mac app bundles, each archive has
two files at its root: the executable (`.exe` on Windows) and `THIRD-PARTY-NOTICES.md`.
The notices start with Model Runner's own license and list the third-party licenses
for that program.

Both `ck-broca-darwin-arm64.zip` (Apple silicon) and `ck-broca-darwin-x64.zip`
(Intel) contain only `Model Runner.app`. The executable is
at `Model Runner.app/Contents/MacOS/ck-broca` and the notices are at
`Model Runner.app/Contents/Resources/THIRD-PARTY-NOTICES.md`. The app also contains
its `Info.plist`, icon, signature and notarization ticket. The bundle lets macOS
ask for local network access as **Model Runner** rather than **ck-broca** and
explain why: “CortexKit reaches the model servers that you set up on this network,
or the internet through its proxy.”
Keep the whole app when installing it; copying just `ck-broca` breaks the signature.

The build generates the notices with the pinned `third-party-notices` action from
`cortexkit/commons`, before packaging and macOS notarization, and checks them again in the
finished ZIP. Third-party components that Cargo does not know about are listed in
`licenses/components.json`.
The release also has the exact tagged `release-manifest.json` with `requires_core`,
`windows` status, `stores` and `formats`, and `module-broca.md`: the tagged `docs/module/broca.md`, the
Model Runner's page for the public documentation site
(<https://docs.cortexkit.io/modules/broca/>). The page has a sibling
`module-broca.md.sha256` in the same `shasum -a 256` format as the archives. The build
runs each Windows executable with `--version` and checks that it reports the expected
release version, just as on other platforms. Separately, both the local preflight and
the release workflow require successful native Windows and Mac jobs on the tagged commit.
The manifest records `windows.status == "complete"` and
`windows.native_suite_passed == true`.

Both Linux targets use checksum-pinned Zig and cargo-zigbuild to build against
glibc 2.28, the CortexKit core minimum. Before packaging, the workflow uses
`readelf -V` to verify that neither Linux executable requires a newer glibc.

`build-binaries.sh` stamps `ck-broca` with its commit, which `ck provenance` shows, and
the workflow refuses a finished program that doesn't name it. It also renames the build
machine's folders in the source file names that compilers write into the programs, such
as `/home/runner/.cargo` to `/cargo`. Before the upload, every platform's finished ZIPs
are refused if a program still names the checkout, Cargo's home or the user's home
folder, and the message says which program, which name and how often. The same step
refuses a program that holds test-only code, by the markers in
`scripts/nonshipping-markers.sh`.

The macOS build keeps `ck-broca`'s debug symbols beside the unsigned programs in
`mac-release-pack` (Apple silicon) and `mac-release-pack-x64` (Intel). Neither
artifact is published. Both signed packages are built on Apple silicon. The
startup check runs each package on its own processor on macOS 15, the oldest
version Model Runner supports. The library and service tests also run on both.

The workflow first verifies the commit, tag, manifest and module page, and that
`build_run` is a successful rehearsal of the same commit. The `draft` job
then runs `github-assets.sh check` to check the manifest, earlier GitHub releases and
the notes file against those releases, and to pass `first-version` to the shared
`release-text` action from `cortexkit/commons` (pinned by full commit, like
`third-party-notices`). `first-version` is this version when no non-draft,
non-prerelease GitHub release exists yet, and empty once one exists, so only the first
public release omits `What's new`. The action reads `release-manifest.json` and
`docs/module/broca.md`, and `github-assets.sh draft` creates a GitHub draft with the
step's `title` and `text-file` and saves the `release-text` folder as an artifact. The
title is `Model Runner (Broca) X.Y.Z` (the heading of `docs/module/broca.md`,
`(Broca)`, and the version without `v`). The text is the shared CortexKit wording: the
first sentence of `docs/module/broca.md`, the install/upgrade note, the minimum
required core version from `release-manifest.json`'s `requires_core`, and a link to
<https://docs.cortexkit.io/modules/broca/>. From the second public release on it ends with a
`What's new` section holding `.cortexkit/release-notes/vX.Y.Z.md` (a leading `# `
heading is left out), never a list of commits; the first public release has no
`What's new` section. `verify-assets` downloads the packages of that rehearsal and
refuses them unless their digest is the one given as `packages`, so nothing but the tested
files can go out. It adds the manifest, the module page and the page's checksum, uploads the
complete asset set (27 files) to that draft, downloads each asset from GitHub Releases
by ID, and compares the bytes and checksums against the uploaded files. Before the
upload and after the download it also checks the exact ZIP members: the app bundle
for macOS `ck-broca`, or the executable and notices for a plain program. The `publish`
job downloads `verified-inventory` and the
`release-text` artifact and, before making the draft public, rechecks that the draft's
asset IDs and tag commit are unchanged, that the draft's title and text on GitHub still
match `title.txt` and `text.md`, and that <https://docs.cortexkit.io/modules/broca/> answers
HTTP 200. The docs check runs only when publishing, not at draft creation, in a
rehearsal or in a dry run, so a dead docs link leaves the draft unpublished. Failed
asset checks, changed draft text or a dead docs link leave only a draft; a
failed publish job can be run again from its artifacts once the cause is fixed.
Inspect the failed job and the draft before retrying; the script will not overwrite
an existing draft or republish a released version.

## macOS signing

Configure these repository Actions secrets (no local signing credentials are used):

- `DEVELOPER_ID_APPLICATION_CERTIFICATE_BASE64`
- `DEVELOPER_ID_APPLICATION_CERTIFICATE_PASSWORD`
- `APP_STORE_CONNECT_API_KEY`
- `APP_STORE_CONNECT_API_KEY_ID`
- `APP_STORE_CONNECT_API_ISSUER_ID`

The workflow imports the Developer ID Application certificate into a throwaway
keychain under `RUNNER_TEMP` and writes the App Store Connect key to a private file.
It removes both and restores the runner's keychain search list even if packaging fails.
The pinned `macos-module-app` action signs `Model Runner.app` with hardened runtime,
notarizes it, staples the ticket to the app, and writes the final ZIP and checksum.
In `mode: check` it reopens the finished ZIP to check the app layout and notices,
verify the signature and stapled ticket, and run the bundled executable.
`broca-session` is signed and checked as a standalone executable. Its ZIP is
checksummed only after Apple accepts notarization. A standalone executable cannot
be stapled; Gatekeeper checks its ticket online on first run.
There is no ad-hoc or unsigned fallback for macOS. Linux and Windows assets are
checksum-verified, not platform-signed by this lane.

### Check a finished macOS ZIP by hand

Put the ZIP and sidecar together. On an Intel Mac, use `ck-broca-darwin-x64.zip`
in the first line below. From that directory, with `scripts/release/release.py`
available from the release checkout, run:

```bash
archive=ck-broca-darwin-arm64.zip
shasum -a 256 -c "$archive.sha256"
python3 /path/to/broca/scripts/release/release.py check-archive "$archive"
scratch=$(mktemp -d /tmp/broca-verify.XXXXXX)
ditto -x -k "$archive" "$scratch"
app="$scratch/Model Runner.app"
plutil -p "$app/Contents/Info.plist"
codesign --verify --strict --verbose=2 "$app"
codesign --display --verbose=4 "$app"
xcrun stapler validate "$app"
"$app/Contents/MacOS/ck-broca" --version
```

In the plist, expect `io.cortexkit.broca` and the local network explanation above.
Check that `codesign --display` shows the expected Developer ID Application team,
hardened runtime (`runtime` in the flags), and a timestamp, and that `--version`
reports the release version. If you have the generated notices, compare them byte
for byte with the copy under `Contents/Resources/`.
