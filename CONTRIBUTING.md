# Contributing

Thanks for taking the time. Issues and pull requests are welcome; for a larger change, open an issue
first so we can agree on the approach before you spend time on it.

## Setup

You need [Bun](https://bun.com) 1.4+ and Docker.

```bash
bun install
bun run services:up   # PostgreSQL, RabbitMQ, NATS and Redis (standalone and cluster) for the tests
bun run check         # type check every workspace
bun run test          # unit tests, the conformance suite on every driver, the core end to end
bun run fmt           # format
bun run docs:dev      # the documentation site
bun run docs:check    # broken links and anchors in docs/, and an out-of-date API reference
bun run docs:generate # rewrite docs/api from the JSDoc; commit it with the JSDoc change
```

The library runs on Node, Bun and Deno. Bun is the package manager and the test runner, not a
runtime the library may rely on: code under `packages/broker-kit/src` uses web-standard APIs, and
Node's `Buffer` only where a client library hands one out or requires one.

## The integration stand

`integration/` checks the packed package the way a stranger installs it, every step in Docker. See
[`integration/README.md`](integration/README.md):

```bash
cd integration && bun install
bun run stand install            # the tarball on Node, Bun and Deno, types under nodenext and bundler
bun run stand usage interop      # every documented example, and services in other languages
bun run stand drivers            # the conformance suite on the oldest and newest brokers and clients
bun run stand resilience         # broker restarts, partitions, killed workers (about 75 minutes)
```

## Code in the documentation

Every code example in `docs/` comes from working code in `integration/stands/usage` or
`integration/stands/interop`. To change an example, change it in the stand between
`// #region <name>` and `// #endregion`, make the stand pass, then run `bun run snippets`, which
copies it into every page marked `<!-- snippet: <path>#<name> -->`. CI fails when a page does not
match the stand. Do not edit a marked block by hand.

## Changing how messages are delivered

A change to the driver contract or to a delivery feature (delays, retries, dead letters,
deduplication, fan-out...) must hold on every backend. Decide for each one whether it is native,
emulated by its driver, or unsupported (declared in the driver's capabilities, so the core fails at
startup instead of ignoring an option); add a scenario to the conformance suite in
`packages/broker-kit/src/conformance`; and make it pass on every driver.

## Pull requests

- Keep the change focused, with tests next to the code (`*.test.ts`, `bun:test`).
- `bun run check`, `bun run fmt --check`, `bun run test` and `bun run snippets --check` pass.
- Note user-visible changes in `packages/broker-kit/CHANGELOG.md` under an "Unreleased" heading at
  the top; add it if it is not there yet.
