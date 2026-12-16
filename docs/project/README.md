# docs/project/: how we work together

The shared memory between the project owner and Claude. Chat replies stay short; anything long
(plans, reasoning, demo scripts) lives in `docs/`, so nobody scrolls back through old chats.
(Until 9 Dec 2026 this folder was `collab/`.)

## The files

| File | What it is | Who writes it | Read it when |
| --- | --- | --- | --- |
| `STATUS.md` | One screen: what works, what changed, what is waiting on you | Claude, end of every session | Start of every session |
| `INBOX.md` | Your requests, answers and decisions, any order, any language | You | Claude reads it first |
| `PLAN.md` | Phases, next actions, owner of each | Claude proposes, you approve | Choosing what to do next |
| `log/YYYY-MM-DD.md` | Session notes: what was done, measured, dead ends | Claude | For the detail behind STATUS |
| `decision-log.md` | Original one-line decisions | (closed) | History; new decisions are ADRs in `../adr/` |
| `history/` | Brainstorm, first task list, kickoff chat | (closed) | Background |

The demo script is `../how-to/give-the-demo.md`; research notes `../explanation/related-work.md`.

## The loop

1. **You:** write what you want in `INBOX.md` (a line is enough), then tell Claude
   "read docs/project and continue".
2. **Claude:** reads `STATUS.md` + `INBOX.md` + the plan item, does the work, then updates
   `STATUS.md`, adds `log/<date>.md`, moves handled INBOX items to "Done", writes an ADR for any
   significant decision, and puts questions for you under **Waiting on you**.
3. **Chat reply:** 3 to 6 lines: what changed, what you need to decide or run, where the detail is.

## Conventions

- Numbers come from a run, with the file that produced them; anything not measured says so.
- Each plan item has an owner: **You** (your machine, account or decision) or **Claude**.
- "Blocked" always names what unblocks it.
