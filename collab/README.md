# collab/ — how we work together

This folder is the shared memory between you and Claude. Chat replies stay short; anything
long (plans, reasoning, research, demo scripts) lives here, so neither of us has to scroll
back through old chats or repeat context.

## The files

| File | What it is | Who writes it | Read it when |
| --- | --- | --- | --- |
| `STATUS.md` | One screen: what works, what changed last session, what is waiting on you | Claude, end of every session | Start of every session (you and Claude) |
| `INBOX.md` | Your requests, answers and decisions, in any order, any language | You | Claude reads it first, every session |
| `PLAN.md` | The trajectory: phases, next actions, owner of each | Claude proposes, you approve | When choosing what to do next |
| `DEMO.md` | Step-by-step demo script with commands, expected output, fallbacks, examiner Q&A | Claude | Before a presentation or review |
| `RESEARCH.md` | What other GDELT / big-data projects and papers do, and what we took from them | Claude | When deciding features or writing the report |
| `log/YYYY-MM-DD.md` | Session notes: what was done, why, what was measured, dead ends | Claude | When you want the detail behind STATUS |

Decisions that are final still go to `conversations/DECISIONS.md` (the project's decision log).

## The loop

1. **You:** write what you want in `INBOX.md` (a line is enough), then tell Claude
   "read collab and continue". Short is fine: the context is already here.
2. **Claude:** reads `STATUS.md` + `INBOX.md` + the relevant plan item, does the work, then
   - updates `STATUS.md` (replaces it, stays one screen),
   - adds `log/<date>.md` with the detail,
   - moves handled INBOX items to "Done" with a pointer to where the answer is,
   - puts any question for you at the top of `STATUS.md` under **Waiting on you**.
3. **Chat reply:** 3 to 6 lines: what changed, the one thing you need to decide or run, where
   the detail is.

## Conventions

- Numbers in these files come from a run, with the file that produced them; anything not
  measured says so.
- Each plan item has an owner: **You** (needs your machine, account, or decision) or
  **Claude** (can be done from the build sandbox).
- "Blocked" always names what unblocks it.
