# AGENTS.md

## Mission

`lvmcryo` purges and fills with liquid nitrogen (LN₂) the cryostats of the SDSS-V Local Volume Mapper (LVM) spectrographs at Las Campanas Observatory. It opens and closes the solenoid valves, which are connected to network power switches (NPS), monitors the thermistors that detect when a cryostat is full, and records and notifies the result. It is used as a command line interface, by staff and from a Kubernetes cronjob, and as a REST API.

`lvmcryo` is an `asyncio` application that controls real hardware, often without anybody watching. A valve that remains open is a safety hazard (oxygen displacement and overpressure), and a fill that does not happen can warm up the detectors. Correctness and safety matter more than convenience.

Keep changes small, correct, and consistent with the existing architecture. Prefer the least invasive fix that preserves the behaviour of the CLI, the API, and the library.

## Project structure

- `src/lvmcryo/__main__.py` — The `lvmcryo` command line interface (`typer`): `ln2`, `list-profiles`, `clear-lock`, `abort`, `close-valves`, `ion`, and `auto-fill`.
- `src/lvmcryo/runner.py` — `ln2_runner()`, the entry point for the CLI and the API, which resolves the parameters and manages the lock, the database record, and the notifications. Also `fill_runner()`, which runs the purge and fill, and the post-fill data collection and plots.
- `src/lvmcryo/config.py` — The `Config` model with the parameters of a fill, and `get_internal_config()`.
- `src/lvmcryo/config.yaml` — Internal configuration: defaults, profiles, valves, notifications, and API routes. It can be overridden with the file in `$LVMCRYO_CONFIG_FILE`.
- `src/lvmcryo/handlers/` — `ln2.py` (`LN2Handler`, which checks the system and coordinates the valves, alerts, and aborts), `valve.py` (`ValveHandler` and the commands to the NPS), and `thermistor.py`.
- `src/lvmcryo/notifier.py`, `src/lvmcryo/templates/` — Slack and email notifications.
- `src/lvmcryo/validate.py` — Validation of the temperatures after a fill.
- `src/lvmcryo/tools.py` — Lock file, database, alerts, and other helpers.
- `src/lvmcryo/server/app.py` — The REST API (`fastapi`). It needs the `server` dependency group.
- `src/lvmcryo/scripts/manual-fill.sh` — Script used by the LCO staff to run an emergency fill.
- `tests/` — `pytest` tests. The fixtures in `conftest.py` simulate the valves, the devices, and the LVM API.
- `Dockerfile` — Image used for the automatic fills and the API. It installs the versions in `uv.lock`.
- `pyproject.toml` — Package configuration, dependencies, and `ruff`, `ty`, and `pytest` settings. Dependencies are managed with `uv` (`uv.lock`).

The user documentation is in the [SDSS wiki](https://sdss-wiki.atlassian.net/wiki/x/kAB7E).

## Working rules

- Never change the logic that opens or closes valves, or that decides whether it is safe to do so (timeouts, thermistors, O₂ alarms, e-stops, pre-fill checks, lock file, signals, and aborts) without calling it out explicitly.
- If something fails, all the valves must end closed. The only exception is when another process has the lock and this one has not opened any valve, since closing them would interrupt the other fill. The timeout set in the NPS when a valve is opened is the last line of defence: do not remove it.
- Do not run commands that connect to the actors or the LVM API, or that send notifications, unless explicitly asked. `--dry-run` does not operate the valves, but it still connects to the devices and writes to the database.
- Preserve backwards compatibility of the CLI options, environment variables (`LVMCRYO_*`), configuration file, profiles, and API routes unless a task explicitly requires a breaking change. The cronjobs, `manual-fill.sh`, and other services depend on them.
- The parameters are resolved in this order: function arguments or command line, environment variables, profile, `defaults` in the configuration file, and `Config` defaults. This depends on `ParameterOrigin`: a parameter without the correct origin is silently ignored. When adding one, update the CLI, `ln2_runner()`, and `Config`.
- `typer` includes its own copy of `click`. Do not import `click`, since its classes are different.
- Do not hardcode values that belong in the configuration file, such as actor names, routes, times, and limits.
- Do not block the event loop, since that also blocks the valve timeouts and the alerts. Run blocking or CPU-heavy work in an executor.
- Avoid unrelated refactors or broad cleanup in the same patch.
- Add or update tests for any bug fix or feature change that affects runtime behaviour. Tests must not require any hardware or network. The fixtures in `conftest.py` block the connections, including the emails: do not disable them. Keep them fast and independent, and mock long waits.
- New and changed code should aim for full test coverage. This is not a blocking requirement, but the overall coverage should not decrease.
- Match the surrounding style and naming conventions of the file being edited.
- New Python files start with the same header as the existing files, followed by `from __future__ import annotations`.
- `lvmcryo` requires Python 3.12 or newer, and is tested up to Python 3.15.
- Add dependencies with `uv add` (or `uv add --group <group>`) and keep `uv.lock` in sync. Declare the packages that are imported directly. Do not upgrade unrelated packages in the lockfile, since those are the versions that are deployed.
- Do not use `include-group` in the dependency groups in `pyproject.toml`. `sdsstools` reads that file to get the version, and its TOML parser fails with arrays that mix strings and tables.
- Use the `README.md` file only for installation instructions and high-level descriptions.
- Refer to the product as `lvmcryo`, always in lowercase.

### Git and GitHub workflow

- Do not commit or push anything without explicit permission.
- Unless explicitly asked, commit the changes directly to main, but do not commit and push in one action, since the user may change their mind and want to open a PR with the just committed changes.
- Try to follow the 72/80 rule for commit messages. It's OK to go a bit over 72 (but ideally no more than 80 characters) if necessary for clarity.
- Keep PR titles reasonably short (ideally no more than 60 characters but more if needed for clarity).
- Use the `gh` CLI for all GitHub interactions.
- When asked to work on an issue, assign it to the user, and create a branch prefixed with the type and issue number (for example `fix/42-short-description` or `feat/42-short-description`).
- Reference the issue number in commit messages, and include `Closes #42` (or `Fixes #42`) in the PR description so that GitHub links and closes the issue on merge.

### Maintaining the CHANGELOG.md file

- The second level header is the release version, in the format `## <version> - <release-date>`, with ISO dates (for example `## 0.6.1 - 2026-09-14`). Possible subsections, in this order, are:
  - `### 💥 Breaking changes` for breaking changes.
  - `### 🚀 New` for new features.
  - `### ✨ Improved` for improvements on existing features.
  - `### 🔧 Fixed` for bug fixes.
  - `### ⚙️ Engineering` for behind-the-scenes changes that do not affect the user (packaging, linting, build system, etc.)
- Changes to the currently untagged version go under `## Next release`.
- Use `*` for the list items, as in the rest of the file.
- When opening a PR for a change, the change must be preceded by a link to the PR in the format `* [#<PR-number>](https://github.com/sdss/lvmcryo/pull/<PR-number>): <text describing the change>`. Use full links, not bare `#<PR-number>` references. If a change comes from several PRs, link all of them, separated by commas.
- If a PR has multiple changes in the same subsection, list the PR once followed by a nested list with one sub-item per change.
- Keep the entries short, with items with PR numbers on top and ordered by PR.
- Always keep the Markdown files properly formatted and linted. Do not hard-wrap lines.

### Tagging

- When asked to tag, always confirm with the user if you do not receive a tag version or a semantic part to update (for example `Tag a new minor version`). The tag name should NOT be prefixed by a `v`. Update the version in `pyproject.toml` (and `uv.lock`), and update `CHANGELOG.md` by converting the `Next release` section to the released format. Commit as `Release <version>`.
- After tagging and pushing, bump the version to the next alpha release using PEP 440 format (e.g., from `0.6.1` bump to `0.6.2a1`) with a commit message `Bump version to <version>`. Do not add the `Next release` header in the `CHANGELOG` until the first change.
- Pushing a tag triggers the release workflow, which creates the GitHub release from `CHANGELOG.md` and publishes the package to PyPI, and the Docker workflow, which builds and pushes the image. Pushing to `main` updates the `latest` image.

## Validation commands

`uv sync` installs everything needed for development. Run the smallest relevant validation for the scope of the change. Typical commands:

- `uv run pytest`
- `uv run ruff check .`
- `uv run ruff format --check .`
- `uv run ty check`
- `npx -y markdownlint-cli AGENTS.md CHANGELOG.md README.md` (if the documentation changed)

If a `ty` diagnostic cannot be fixed, silence it on that line with `# ty: ignore[<rule>]` and a comment explaining why.

## Before finishing

- Verify the relevant checks pass before claiming completion.
- Summarise the verification commands and outcomes in the final response.
- Keep commit messages and PR summaries focused on the behaviour that changed.

## Communication expectations

- Be explicit about assumptions when something is ambiguous.
- Call out risk or edge cases when a fix changes observable behaviour, especially anything that affects the valves or whether a fill runs.
- If a task is blocked by missing context, ask for the required information instead of guessing.
