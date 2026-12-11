# Contributing to yasinql

Thank you for your interest in contributing to `yasinql`!

## Development Setup

```bash
git clone https://github.com/Vicious-Cycle/yasinql.git
cd yasinql
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Running Tests & Docs

```bash
pytest -v
python3 -m mkdocs build --strict
```

## Pull Request Guidelines

- Keep changes focused and include tests for new features or bug fixes.
- Ensure `pytest -v` passes with zero failures.
- Use Google-style docstrings for public classes and methods so `mkdocstrings` stays up to date.
