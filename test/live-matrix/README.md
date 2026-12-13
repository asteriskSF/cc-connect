# Matrix live check

An opt-in harness that runs the Matrix bridge's live check by itself and writes a
screenshot report, so a person reviews one page instead of clicking through nine
steps in Element.

**It is opt-in and paid.** Each run spends about 12 Claude turns on the plan of
whoever runs it: up to 2 more when step 5 needs follow-ups, and a few for the fork
steps; never more than 25. Without `LIVE_MATRIX=1`, `run.sh` prints `skipped: set LIVE_MATRIX=1`
and exits 0 before building anything. `go test ./...` and CI never start it.

## Run it

1. Copy `config.example.toml` outside the repo, fill it in, and `chmod 600` it.
2. Run from the checkout you want to check:

   ```bash
   LIVE_MATRIX=1 LIVE_MATRIX_CONFIG=<private run config> test/live-matrix/run.sh
   ```

3. Open `test/live-matrix/report/index.html`.

The last line is `exit 0` when no step failed and `exit 1` otherwise, and that is
the exit status.

Needs Go (the toolchain `go.mod` selects), Node 20 or later, and network access the
first time, to fetch Element Web and Playwright's Chromium into user caches
(about 400 MB). Chromium needs its system libraries (`npx playwright install-deps`).

## What a run does

1. Builds `./cmd/cc-connect` with `-tags 'goolm no_web'` from the checked-out tree.
2. Checks the pinned Element Web release against its sha256 (fetched once into
   `~/.cache/cc-connect-live-matrix`); a mismatch stops the run with an error naming
   the file. Playwright and Chromium come from `package-lock.json`.
3. Registers two throwaway accounts through the normal registration API: an
   operator (set as the bridge's `require_member`) and a bridge. The registration
   token is read in place and never printed or logged.
4. Starts the bridge with a temporary data folder and an empty work folder, creates
   a DM and a meeting room, and logs in to Element Web, served from localhost, as
   the operator.
5. Runs the nine steps of the live check (below). Each verdict comes from the
   homeserver's events, read with the operator's token; a screenshot is evidence
   for a person, never the pass condition.
6. Always, also on failure or Ctrl-C: stops the bridge (only the process it
   started, by PID), deactivates both accounts and checks that they can no longer
   log in, removes the temporary folders and the agent's Claude history for the
   temporary work folder, and writes the report.

| # | Step | Passes when the homeserver shows |
|---|---|---|
| 1 | DM, with a word to remember | an agent reply in the DM after the step-1 message |
| 2 | The word recalled in a meeting room via `@name` | an agent reply in the meeting room containing the word |
| 3 | `@room` | an agent reply in the meeting room after the `@room` message |
| 4 | An edit | the agent's reply following the `m.replace` event |
| 5 | React to a 💡 suggestion, then react again (if none follows step 4's turn, the harness sends up to two task-like follow-ups and waits after each; the report names how many turns it took) | exactly one `m.notice` edited to "💬 you sent:", exactly one agent reply after the first reaction and none after the second |
| 6 | `/rename` | the bot's `m.room.member` displayname event with the new name |
| 7 | `/fork` | an invitation from the new account and its reply containing the word; SKIPPED without `fork_command` |
| 8 | Silence when another member is addressed | no message from the first bridge in the meeting room within 60 s; SKIPPED with step 7 |
| 9 | SIGTERM while a turn is in flight, then a start | SIGTERM is sent after the bridge's typing notice for the step-9 message and before any reply; exactly one agent reply within 120 s of the start (zero or two fail) |

The report shows server names as `<server>`, in its text and in the screenshots.
It is git-ignored; it still names the throwaway accounts, so read it before you
share it.

The harness never touches another bridge, its config or its data folder. The
fork made in step 7 belongs to `fork_command`: its account and process are not
the harness's to stop.

## Unit tests

`npm test` checks the event assertions and the config merge without a homeserver.
