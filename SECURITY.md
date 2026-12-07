# Security Policy

## Reporting a Vulnerability

If you discover a security issue or accidentally exposed credential, please avoid opening a public issue with sensitive details. Instead, contact the repository maintainer directly via GitHub profile links or email.

## Secret Hygiene Rules

- Never commit `.env`, `credentials.json`, service account keys, API tokens, or raw database connection strings.
- Always use `.env.example` and `*.sample.json` templates with placeholder values.
- All configuration values must load through environment variables (`os.getenv`) at runtime.
