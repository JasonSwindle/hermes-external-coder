# external-coder docs

Documentation site for the `external-coder` binary, built with Astro and Starlight (static output, built-in Pagefind search). CI checks the documentation against this repository's source tree (`src/*.rs` is the source of truth), builds the site, and deploys it to GitHub Pages on pushes to `main`.

## Layout

- `src/content/docs/` — the six documentation pages:
  `install.md`, `first-job.md`, `configuration.md`, `cli.md`, `jobs-and-receipts.md`,
  `troubleshooting.md`.
- `src/content.config.ts` — Starlight content collection definition.
- `astro.config.mjs` — Starlight integration, title, and manual sidebar.
- `scripts/docs-check.py` — stdlib-only Python 3 checker that validates the pages
  against the Rust source tree.
- `../../.github/workflows/docs.yml` — CI: runs the checker against this
  repository, builds the site, and deploys it to GitHub Pages on pushes to `main`.

## Build

```sh
pnpm install && pnpm build
```

## Run the checker

`--repo` defaults to the binary repository root (two levels up from
`docs/scripts/`), so it works from either the repository root or `docs/`:

```sh
python3 docs/scripts/docs-check.py
python3 scripts/docs-check.py
```

Point `--repo` at another checkout when needed:

```sh
python3 scripts/docs-check.py --repo ../other-checkout
```

Print the sorted environment-variable set derived from the source:

```sh
python3 scripts/docs-check.py --list-env
```
