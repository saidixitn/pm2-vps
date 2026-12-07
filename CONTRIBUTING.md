# Contributing

Thank you for contributing. Please follow these guidelines when submitting changes:

## Workflow

1. Create a focused branch from the default branch (`git checkout -b feat/your-change`).
2. Keep credentials out of git—verify `.env`, `*.json` keys, and logs are ignored by `.gitignore`.
3. Run Python syntax verification before opening a pull request:
   ```bash
   python3 -m compileall -q .
   ```
4. Open a pull request describing what changed and why.
