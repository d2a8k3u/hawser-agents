# Versioning

What can an upgrade within 1.x change? `hawser-agents` follows [Semantic Versioning](https://semver.org/) from 1.0.0: the API listed below stays compatible, and your unfinished runs resume as long as you pass unchanged inputs. An upgrade can still raise the [store schema](#store-schema) version, drop an old Python, Node or Postgres version, or change behaviour in a [security fix](#security-fixes) that has no compatible form. Python names come first on this page, with TypeScript names in brackets where they differ.

## What the promise covers

Covered:

- The names exported from `hawser_agents` (`hawser-agents` in TypeScript), with their documented behaviour and defaults.
- The arguments and exit codes of `hawser-agents-migrate`.
- The Python extras `postgres` and `encryption`.
- The schemas of [agent files](agent-files.md#keys).
- The names and fields of the documented [log events](observability.md#logs).

Not covered:

- Submodules, names with a leading underscore, the native module and the Rust crates.
- The text of error messages.
- Journal rows and entries as the store holds them. Read them through the API.
- The `gen_ai.*` span attributes, because the OpenTelemetry GenAI conventions are still in development. See [Captured content](observability.md#captured-content).
- Timing and memory use.

## Patch, minor and major releases

| Release | What it can bring |
| --- | --- |
| Patch | Fixes. No new API, no store schema change, no dropped runtime. |
| Minor | New API, and new optional parameters, fields, log fields and members of event unions. A higher store schema version. No support for a Python, Node or Postgres version that its own project no longer supports. Changes to the model table as providers add or retire models. |
| Major | Every incompatible change, including any change that stops an unfinished run from resuming. |

## Unfinished runs

Each 1.x release resumes the unfinished runs of every earlier 1.x release, given unchanged inputs, and opens every sealed entry format that an earlier 1.x release wrote. The reverse is not promised, so upgrade every process that shares a store. See [Upgrade the SDK](stores.md#upgrade-the-sdk).

## Store schema

A minor release that raises the store schema version says so first in its changelog entry. Install that release and run its `hawser-agents-migrate` before you start your app on it. Older releases then refuse the store. See [Migrate the store schema](stores.md#migrate-the-store-schema).

## Your own implementations and objects

A custom `Store` or `MemoryPort` gets a new required member only in a major release. A new feature may need an optional member and raises `TypeError` on an implementation without it, as `list_runs` (`listRuns`) does on a custom `Store` today.

Build SDK objects with their constructors and `tool()`. A minor release may add a field to a result or tool type, so in TypeScript an object of such a type that you write by hand, for example a `Tool` or a `RunResult` in a test, may stop type-checking.

## Security fixes

A patch release may change behaviour to fix a security problem when no compatible fix exists, and its changelog entry says so first. The promise about unfinished runs still holds: a fix that would stop them from resuming ships only as a new major release, and the advisory says that 1.x stays affected.

[SECURITY.md](../SECURITY.md) says which releases get security fixes and for how long.

## Releases before 1.0.0

0.x releases carry no compatibility promise. To move from 0.1.x to 1.0.0, follow the [changelog](../CHANGELOG.md).
