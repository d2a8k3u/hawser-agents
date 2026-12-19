# Vendored crates

## saphyr-parser

`saphyr-parser/` is version 0.4.1 of the [saphyr-parser](https://github.com/saphyr-rs/saphyr) crate, which the core uses to read YAML agent files. It is licensed MIT OR Apache-2.0; the license texts are in `saphyr-parser/LICENSE` and `saphyr-parser/.licenses/`.

It differs from the published 0.4.1 in one place, `src/scanner.rs`, `stale_simple_keys`: a possible implicit key is dropped once the scanner is more than 1024 characters past it, inside flow collections (`{...}`, `[...]`) as well as outside them. The published crate applies that limit only outside flow collections, so a long flow mapping in an agent file makes the scanner carry its candidate keys across the whole input.

`crates/hawser-agents-core` depends on it by path, so the Python source distribution includes it. To update it, replace the directory with the new release and apply the change to `stale_simple_keys` again; `crates/hawser-agents-core/tests/yaml.rs` and `hosts/rust/tests/yaml_bounds.rs` cover it.
