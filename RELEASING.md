# Releasing ForgeDL

ForgeDL follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Its
version is written in one place, `version` in `[project]` of `pyproject.toml`.
`forgedl --version` and `forgedl service status` read it from the installed package
(`importlib.metadata`), so raising it there is the whole change to the version.

ForgeDL is not published to a package index: a release is a version, its changelog
section and a git tag. The tag's GitHub release carries the browser extension of that
version (see [The browser extension](#the-browser-extension)).

The browser extension's manifest, `browser/extension/manifest.json`, has a `version` of
its own, as every browser extension must: it is always the package's, and a test fails
when the two differ.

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
   the lock holds the project's own version, and CI installs with `--locked`. Raise
   `version` in `browser/extension/manifest.json` to the same X.Y.Z.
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
7. Check the release the tag made (below): its assets, and in Firefox,
   `forgedl browser install` adds the extension of version X.Y.Z.

## The browser extension

Pushing the tag runs `.github/workflows/release.yml`. It checks that the tag,
`pyproject.toml` and the extension's manifest have one version, lints the extension, and
publishes the GitHub release `vX.Y.Z` with these assets:

- `forgedl-X.Y.Z.xpi`: the extension signed by Mozilla, unlisted on addons.mozilla.org
  (signed, but not shown on the site). `forgedl browser install` opens it in Firefox;
  Firefox installs only signed extensions for good.
- `forgedl-X.Y.Z.zip`: the same extension, unsigned.
- The wheel and the sdist. The wheel carries the extension's folder, which the Chrome
  family loads unpacked, and the signed file.

Signing needs the API key of the Mozilla developer account (addons.mozilla.org, Tools,
Manage API Keys), in the repository's Actions secrets: `AMO_JWT_ISSUER` (the JWT issuer)
and `AMO_JWT_SECRET` (the JWT secret). The workflow passes them to web-ext through its
environment only and never prints them. Without them, the release has no `.xpi`, and the
run warns that it was not signed. Each version can be signed once: a release whose
signing failed is made again with the next patch version. Mozilla checks every signed
version automatically and may review its code, which is why the extension's code is
never minified.

`forgedl browser install` downloads the signed file from the releases of the repository
that publishes them, `Apog1366/forgedl`. `RELEASES_URL` in
`src/forgedl/browser/__init__.py` is the one place that names it: when another
repository publishes the releases, change it there.

The extension's Firefox id, `GECKO_ID` in the same file (the manifest's
`browser_specific_settings.gecko.id`), is claimed on addons.mozilla.org by the account
whose API key signs its first release, and only that account can sign it from then on.
So the repository that publishes the releases signs them with its own account's key,
in its own Actions secrets.

Listing the extension publicly (on addons.mozilla.org or the Chrome Web Store) is not
part of a release.
