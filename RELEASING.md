# Releasing qdone

## Prerequisites

- npm account with publish access to the `qdone` package
- 2FA enabled on your npm account (OTP required for publish)
- pnpm installed locally
- Node.js >= 16

## Publishing a New Version

1. **Make changes and ensure tests pass:**

   ```
   pnpm test
   ```

2. **Bump the version** in `package.json`.

3. **Prep for publish** — cleans, builds the CommonJS output, and generates `npm-shrinkwrap.json`:

   ```
   pnpm run prep-for-publish
   ```

   Use npm for the shrinkwrap step. Check both version fields and the packed files
   with `npm pack --dry-run`. If dependencies changed, refresh the existing
   shrinkwrap with `npm install --package-lock-only --ignore-scripts` in a clean
   directory containing just the manifest and shrinkwrap. Keep pnpm links out of it.

4. **Review** the version, changelog and shrinkwrap in a PR. Install the packed
   tarball with npm and pnpm in clean locations. Test the CLI, ESM and
   `qdone/commonjs`. Verify the required checks before merging.

5. **Release** the exact reviewed merge. Create only its version tag (for
   example `v2.4.0`) and the corresponding GitHub release. Rebuild from that
   clean revision, check the tarball against the tested artifact and verify
   the publishing account with `npm whoami`.

6. **Publish to npm** (requires OTP):

   - Stable release: `npm publish --tag latest`
   - Pre-release: `npm publish --tag next`

   Verify the registry version, dist-tag, source commit and tarball integrity
   before changing consumer pins.

## Updating SureDone Consumers

After publishing, update these files in [suredone/suredone](https://github.com/suredone/suredone):

- `deploy/versions.sh` — the canonical `QDONE_VERSION` pin (this is what AMI builds actually use)
- `deploy/image/provision.sh` — the `QDONE_VERSION` fallback default (only applies when `versions.sh` is absent)
- `ui/server/package.json` — qdone dependency
- `data-models/reports/package.json` — qdone dependency

Update the installed-version guard and README in `ui/server/scripts/qdone-qualification/`.
Remove a superseded QDone patch and its root `pnpm.patchedDependencies` entry
only after verifying that the installed package covers its behavior.

Then regenerate the lockfile:

```
pnpm install
```

This updates `pnpm-lock.yaml` to reflect the new qdone version in the above `package.json` files.

Create a single PR for all changes.

> **Warning:** `deploy/versions.sh` is sourced by `provision.sh` at startup and overrides
> its `${QDONE_VERSION:-...}` default. If you only update `provision.sh`, the version in
> `versions.sh` wins and new AMI builds will install the old version.

## npm Dist Tags

| Tag | Purpose |
|-----|---------|
| `latest` | Current stable release (default for `npm install qdone`) |
| `next` | Pre-release / development versions |

## CommonJS Build

The `commonjs/` directory is built by `pnpm run build` (called by `prep-for-publish`). SureDone uses `qdone/commonjs` as well as the ESM CLI — this subpath must always be included in published packages. The `files` array in `package.json` controls what's published.

## npm Access

Current maintainers: check with `npm owner ls qdone`.

To add a new maintainer:

```
npm owner add <username> qdone
```
