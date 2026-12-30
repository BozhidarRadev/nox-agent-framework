# Contributing

Thank you for considering a contribution.

## Development setup

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
```

## Quality checks

```bash
ruff check src tests examples benchmarks
ruff format src tests examples benchmarks
mypy src/nox_agent
pytest --cov=nox_agent --cov-report=term-missing
```

## Guidelines

- Keep the core runtime free of mandatory third-party dependencies.
- Add tests for lifecycle, reliability, and failure isolation when changing those paths.
- Do not commit secrets, credentials, local databases, or machine-specific paths.
- Document implemented behavior only. Mark future work as planned.
- Prefer small, reviewable changes.

## Reporting issues

Include the Python version, operating system, configuration, and a minimal reproduction.
Do not paste tokens, private keys, or production logs.
