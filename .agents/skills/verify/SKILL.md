---
name: verify
description: Verify Torii's local CLI and offline persistent coordinator behavior, with explicit authorization for live Telegram checks.
---

# Verify Torii

Offline tests use fake Telegram transport and native providers. They do not
establish live Telegram or model behavior.

## Launch

Run `/usr/bin/python3 scripts/verify-local.py` from the repository root. Read
the printed proof path and `result.json`.

## Drive

Select additional coverage from [the feature map](features/README.md).

For authorized live work, follow the live verification guidance in `README.md`.
Select a separate bot, topic, state directory, and native session before
starting `serve`. Confirm one poller owns the bot. Never start a second poller
against the running service. Pairing, `/ping`, and `--pair-only` send Telegram
messages. Report an unverified live path when authorization is absent.

## Evidence

A proof directory alone is not a pass.

For live checks, record the authorized action and observed reply in the same
topic, plus the relevant delivery outcome. Redact identities and content.
Never copy credentials, pairing secrets, settings, native transcripts, or the
live database into proofs. Label fake-provider results offline.

## Cleanup

For authorized live checks, stop only processes created by that check. Preserve
evidence and existing agent history.
