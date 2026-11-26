# Project 1 - Data Engineering

## Development setup

Create a virtual environment with Python 3.12.

```sh
python -m venv .venv
```

Activate it with `.venv\Scripts\Activate.ps1` in PowerShell or
`source .venv/bin/activate` in Bash or Zsh. Then run the setup and checks.

```sh
pip install -e ".[dev]"
pre-commit install
pre-commit run --all-files
pytest
```

Run `ruff check .` to lint and `ruff format .` to format. Git checks commit messages
against the Conventional Commits format, for example `chore: scaffold the project`.
Keep the virtual environment active when committing so the hooks can use the installed
development tools. You can also run the checks as `python -m pre_commit run --all-files`
and `python -m pytest`.

For pipeline configuration, copy `.env.example` to `.env` and fill in the PostgreSQL
credentials. See the [shared contract](docs/contract.md) for the environment variables.

Run `python -m quake_pipeline.config` to validate the variables in the process
environment. If you keep values in `.env`, load them into the environment before
running this command.

At startup, call `load_settings()` and pass the returned settings to the modules
that need them. Call `setup_logging(settings)` once at startup. To attach a run ID
to an event, pass `extra={"run_id": run_id}` to the logger.
