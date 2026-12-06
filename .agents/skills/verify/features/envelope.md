# Envelope credentials

Run `/usr/bin/python3 -m unittest tests.test_vault tests.test_envelopes -v`
under a temporary `TORII_STATE_DIR`. Leave `TORII_VAULT_KEY_FILE` unset.

Offline tests do not prove a live Telegram deep link, `deleteMessage` in a real
private chat, the bot's delete permission in the group, or a vault write by the
running LaunchAgent. Never put a real credential in a test. Use values such as
`FAKE-ENVELOPE-VALUE-0123456789`.
