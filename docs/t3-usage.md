# SLP/1 local T3 adapter — usage

`slp/t3.py` is the only place in this pilot that talks to T3 Code. It is a local
CLI adapter, not a new wire API: it shells out to `~/.local/bin/t3` with argv,
keeps a local journal, and refuses to work when any precondition is unclear.
Contract: `docs/t3-v1.md`. Scope: phase `plans/slp/02.md`.

Python stdlib only. No SSH, no stored MCP URLs, no T3 database access, no
background process.

## What it can and cannot do

Can: read `thread list`/`thread show`, build a dry-run assignment, start one
local pilot thread behind two opt-in gates, reconcile an ambiguous start, and
validate a peer reply against the journal and the live run.

Cannot (by design): send a message to a thread, settle or archive a thread,
interrupt a run, delete anything, accept a task, mark a release, or retry a
start. Those belong to later phases and the task store (01/03).

## Preconditions (checked on every command that touches T3)

1. Hostname is exactly `oracle-sg`.
2. `t3 environment name` starts with `oracle-sg` (the `--local` flag alone only
   selects a checkout; it is not a host pin).
3. The project path is absolute, an existing directory, and resolves (real path,
   no symlink escape) to one of:
   - `/home/ubuntu/projects/tiroot-workflow`
   - `/home/ubuntu/projects/tiroot-auth`
   - `/home/ubuntu/projects/voice-studio`
   - `/home/ubuntu/projects/spinupmail`
4. Every T3 call has a bounded timeout (default 20 s, max 300 s) and its output
   is treated as untrusted: unknown statuses, bad ids, duplicate ids, non-JSON
   payloads and id mismatches are rejected, never repaired.

`--local` is always part of a start argv, together with `--provider pi
--model default`.

## Commands

```bash
python3 slp/t3.py preflight --project /home/ubuntu/projects/tiroot-workflow
python3 slp/t3.py list      --project /home/ubuntu/projects/tiroot-workflow --json
python3 slp/t3.py show      mcp:63ac9cd0-888f-4fa0-a914-4bd76e96cf73 --messages 2
```

`list`/`show` are read-only and safe to run at any time. `--json` prints the
same sanitized structure the module uses internally.

```bash
python3 slp/t3.py assign \
  --project /home/ubuntu/projects/tiroot-workflow \
  --task DEMO-1 --revision 1 --attempt 1 \
  --scope demo --goal "Read-only handshake" \
  --check ack --constraint "no edits"
```

`assign` is a **dry run** by default: it validates the request, runs preflight,
lists the project, scans for duplicates, and prints the exact argv it would use.
It writes no journal and starts nothing. Add `--execute` **and** set
`SLP_T3_PILOT=1` to start one local pilot thread.

```bash
SLP_T3_PILOT=1 python3 slp/t3.py assign ... --execute --json
```

The message is one canonical JSON object (sorted keys, no spaces), exactly the
contract request:

```json
{"attempt":1,"checks":["ack"],"constraints":["no edits"],"goal":"Read-only handshake","kind":"assign","revision":1,"scope":"demo","task":"DEMO-1","v":1}
```

Keys are sorted and separators are tight, so the same request always produces the
same bytes (and the same SHA-256 in the journal).

The journal entry is written **before** `thread start`. After start, the adapter
re-lists the project, re-shows the thread, checks that the thread carries this
exact request as its first user message, and records `threadId` and
`latestRunId` verbatim from `thread show`. A title or peer claim is never used
to infer a run id.

## Ambiguous start → reconcile (never retry)

If `thread start` times out, exits non-zero, prints something that is not a
thread id, or the thread cannot be confirmed, the journal entry becomes
`unconfirmed` and the command exits 5. Do not start again. Run:

```bash
python3 slp/t3.py reconcile \
  --project /home/ubuntu/projects/tiroot-workflow \
  --task DEMO-1 --revision 1 --attempt 1          # report only
# after reading the report:
python3 slp/t3.py reconcile ... --apply
```

`reconcile` scans only threads created around the pending timestamp (bounded:
50 candidates), matches on the exact request message, then:

- exactly one match → `started`, with the run id read from `thread show`;
- no match → `absent` (a new attempt may then be claimed; increments `attempt`);
- more than one match → stays `unconfirmed`, exit 5, needs a human.

## Peer reply validation

```bash
python3 slp/t3.py validate-reply \
  --project /home/ubuntu/projects/tiroot-workflow \
  --task DEMO-1 --revision 1 --attempt 1 \
  --file reply.json          # or - / stdin
```

The reply must match the contract: `v=1`, `kind` in `result|challenge|blocked`,
`task`/`revision`/`attempt` equal to the journal entry, a version `build`, and
1–50 findings with `id`, `verdict`, `evidence`, `owner`, `next`.

The adapter first binds the reply to T3, not to what the peer says:

- the journal entry must be `started`;
- `thread show` must report the same `latestRunId` as recorded
  (a new run invalidates acceptance);
- the thread must be `completed`.

Then it rejects: unknown fields, unknown verdicts (`pass|fail|blocked|unverified`),
duplicate finding ids, empty findings, absolute/`..`/backslash/URL evidence,
evidence outside the project root, and evidence files that do not exist. An
optional `--expect-build` (or the journal's recorded build) turns a different
`build` into a stale-build rejection.

A valid reply returns `next_state: "REVIEWING"` and `review_only: true`. The
adapter never returns ACCEPTED/DONE/RELEASED and never supersedes findings;
supersession of verified ids belongs to the controller phase (03).

## Exit codes

| Code | Meaning |
|---|---|
| 0 | success (dry run, read, confirmed start, reconcile applied) |
| 2 | rejected input or untrusted data: bad request, malformed CLI/reply JSON, unsafe evidence, corrupt journal, wrong revision |
| 3 | duplicate assignment: same project + task + revision + attempt already pending/started/unconfirmed, or a live thread already carries the exact request |
| 4 | preflight/transport: wrong host, wrong environment, missing `t3`, timeout or non-zero `thread list`/`show`, journal lock busy |
| 5 | ambiguous: start outcome unknown or reconcile inconclusive; run reconcile, do not retry |
| 6 | live start requested without `SLP_T3_PILOT=1` (and `--execute`) |

All errors print `error[<kind>]: <sanitized message>` to stderr. Raw CLI
stdout/stderr, URLs and control characters never reach the output.

## Environment variables

| Variable | Use |
|---|---|
| `T3_BIN` | Test override for the `t3` binary path (default `~/.local/bin/t3`) |
| `SLP_T3_STATE_DIR` | Test override for the journal directory (default `state/slp-t3`) |
| `SLP_T3_PILOT` | `1` is required together with `--execute` for a live start |
| `SLP_T3_LIVE`, `SLP_T3_LIVE_THREAD` | Opt in to the two live read-only tests |

Child processes get the parent environment minus keys that look like secrets
(`*TOKEN*`, `*SECRET*`, `*PASSWORD*`, `*CREDENTIAL*`, `*API_KEY*`,
`*PRIVATE_KEY*`).

## Journal

`state/slp-t3/pending.json` (mode 0600, `state/` is git-ignored), guarded by a
non-blocking `flock` on `state/slp-t3/pending.lock`. One entry per assignment
key = `sha256(real project + task + revision + attempt)`:

```json
{"v":1,"entries":[{"key":"…","project":"/abs/path","task":"DEMO-1",
  "revision":1,"attempt":1,"state":"pending","request":"{…}",
  "request_sha256":"…","at":"2026-…Z","threadId":null,"latestRunId":null,
  "build":null,"unconfirmedAt":null,"reason":null}]}
```

States: `pending` → `started`; ambiguous paths → `unconfirmed`; reconcile with
no match → `absent`. Blocking states for duplicate prevention are `pending`,
`unconfirmed` and `started`. A `started` entry cannot be downgraded.

Writes are atomic (temp file, `fsync`, `os.replace`). A corrupt journal, a
symlinked journal/state dir, or a held lock is fatal for that command: the
adapter never rebaselines or repairs pending state. `absent` entries are pruned
first, then older entries beyond the 2000-entry cap.

## Observation phases

`list`/`show` add a `phase` that is observation only: `queued`, `starting`,
`running`, `waiting` (`waitingForInput`), `stale` (no update for 20 min),
`review` (completed), `failed`, `stopped`, `unknown`. Transport and identity
failures are separate error kinds (`timeout`, `missing`, `query_error`,
`malformed`, `unsafe_id`) and are never reported as a false phase.

## Rollback

The adapter is an isolated module plus tests and docs; it installs nothing and
touches no live T3 state while read-only. Rollback = stop calling
`slp/t3.py` and ignore/delete `state/slp-t3/`; no service, cron or upstream file
is involved. A live pilot start is undone only by a human in T3 (the adapter
never settles or deletes threads).
