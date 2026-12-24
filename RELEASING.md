# Releasing ForgeDL

ForgeDL follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Its
version is written in one place, `version` in `[project]` of `pyproject.toml`.
`forgedl --version` and `forgedl service status` read it from the installed package
(`importlib.metadata`), so raising it there is the whole change to the version.

ForgeDL is not published to a package index: a release is a version, its changelog
section and a git tag.

## While the version is 0.x, a minor release may break things

Until 1.0.0, the version is 0.MINOR.PATCH:

- a minor release (0.2.0 after 0.1.x) may break things: a command, an option, the
  configuration file, the database or the service's protocol may change in a way
  that is not backward compatible; its changelog section says what changed;
- a patch release (0.2.1 after 0.2.0) only fixes, and breaks nothing.

From 1.0.0 on, only a major release breaks things, a minor one adds, and a patch one
fixes. Moving to 1.0.0 is a decision of its own, not something a changelog section
brings about.

## Every pull request adds its changelog line

Every pull request adds one line under `## [Unreleased]` in `CHANGELOG.md`, in the
section that fits it (`Added`, `Changed`, `Deprecated`, `Removed`, `Fixed` or
`Security`; a section is added when it is not there yet). The line says what changed
for someone who uses or works on ForgeDL, and ends with its issue: `(#N)`. A pull
request with no line is not ready for review.

## Making a release

A release is made from `main`, with its CI green.

1. Choose the version, X.Y.Z, from what is under Unreleased and the rules above.
2. Raise `version` in `[project]` of `pyproject.toml` to X.Y.Z, and run `uv lock`:
   the lock holds the project's own version, and CI installs with `--locked`.
3. In `CHANGELOG.md`, move everything under `## [Unreleased]` under a new heading
   `## [X.Y.Z] - YYYY-MM-DD`, with the day of the release, and leave Unreleased
   empty above it. At the bottom, `[Unreleased]` now compares `vX.Y.Z...HEAD`, and a
   new `[X.Y.Z]` link compares the tag before it with `vX.Y.Z` (for the first
   release, `93e4ca3...v0.Y.Z`).
4. Put these three changes in one pull request, `Release X.Y.Z`, and merge it into
   `main` when its CI is green.
5. Tag that merge on `main` with an annotated tag, and push the tag:

   ```bash
   git fetch origin
   git tag -a vX.Y.Z -m "ForgeDL X.Y.Z" origin/main
   git push origin vX.Y.Z
   ```

6. Check the tag: an install from it prints `forgedl X.Y.Z` for `forgedl --version`.
