# Security Policy

## Supported versions

| Version | Supported |
| ------- | --------- |
| 0.2.x   | Development |
| 0.1.x   | Yes       |

## Reporting a vulnerability

Please report suspected vulnerabilities privately to the maintainers through GitHub Security Advisories once the repository is published.

Do not open a public issue for:

- credential leaks
- lock bypasses that allow duplicate runtimes
- notification adapters that might expose tokens

Include the affected version, reproduction steps, and impact. You should receive an acknowledgement after the report is reviewed.

## Security notes for users

- The core runtime does not need API keys.
- Optional Telegram delivery reads `NOX_TELEGRAM_BOT_TOKEN` and `NOX_TELEGRAM_CHAT_ID` from the environment. Do not commit those values.
- Structured logs redact common secret field names, but callers should still avoid putting credentials in event payloads.
- The instance lock reduces accidental duplicate processes on one machine. It is not a distributed lock.
