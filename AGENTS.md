# Torii agent instructions

Read [README.md](README.md) for setup, operation, safety, and verification.
Only the configured Telegram owner may submit work.

Persist requests before acknowledging them. Never rerun execution because
delivery failed. Never run two writers against a native session. Preserve
native history, account homes, and credentials. Inspect actual state before
resuming interrupted work. Verify live effects at the target; an exit code
alone is not deployment evidence.

Code has no comments, including lint pragmas. Docstrings and a first-line
shebang are allowed. Before a PR merges, run the test modules it touches with
`python3 -m unittest tests.test_x …`. Run the full suite,
`python3 scripts/verify-local.py`, for risky changes (cleanup, secrets,
startup, accounts, worker launch).
Use the installed `pstack:poteto-mode` workflow when it fits;
otherwise use `.agents/skills/verify/SKILL.md`.

## Torii CLI

Use the CLI command from your Torii rules, not `python3 -m coordinator`: from a
job worktree, `-m` loads the worktree's unmerged code against the live database.
