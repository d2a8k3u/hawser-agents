import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Protocol

from hawser_agents.errors import (
    JournalIncompatible,
    JournalKeyMissing,
    JournalSealCap,
    JournalTampered,
)
from hawser_agents.stores.contract import Journal, Parent, require_appended_seq

ENVELOPE_TAG = re.compile(r"hae[0-9]{1,9}:", re.ASCII)
JOURNAL_KEY_BYTES = 32
CRYPTOGRAPHY_PACKAGE = "cryptography"


@dataclass(frozen=True)
class JournalEncryption:
    keys: Sequence[bytes] = field(repr=False)
    allow_plaintext_rows: bool = False

    def __post_init__(self) -> None:
        keys = self.keys
        if not isinstance(keys, (list, tuple)):
            raise TypeError(
                f"journal keys must be a list or tuple of bytes, got {type(keys).__name__}"
            )
        if not keys:
            raise ValueError("journal keys must hold at least one key")
        for position, key in enumerate(keys):
            if not isinstance(key, bytes):
                raise TypeError(
                    f"journal key {position} must be bytes, got {type(key).__name__}"
                )
            if len(key) != JOURNAL_KEY_BYTES:
                raise ValueError(
                    f"journal key {position} must be {JOURNAL_KEY_BYTES} bytes"
                )
            first_position = keys.index(key)
            if first_position != position:
                raise ValueError(
                    f"journal key {position} repeats journal key {first_position}"
                )
        if not isinstance(self.allow_plaintext_rows, bool):
            raise TypeError(
                "allow_plaintext_rows must be a bool, got "
                f"{type(self.allow_plaintext_rows).__name__}"
            )
        object.__setattr__(self, "keys", tuple(keys))


class EntryCodec(Protocol):
    def seal_new_run(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        parent: Parent | None,
        closes: bool,
    ) -> tuple[str, ...]: ...

    def seal_append(
        self,
        tenant: str,
        run_id: str,
        first_seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> tuple[str, ...]: ...

    def open(self, tenant: str, run_id: str, journal: Journal) -> Journal: ...


class PlaintextEntries:
    def seal_new_run(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        parent: Parent | None,
        closes: bool,
    ) -> tuple[str, ...]:
        return tuple(entries)

    def seal_append(
        self,
        tenant: str,
        run_id: str,
        first_seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> tuple[str, ...]:
        require_appended_seq(run_id, first_seq)
        return tuple(entries)

    def open(self, tenant: str, run_id: str, journal: Journal) -> Journal:
        for seq, text in enumerate(journal.entries):
            if ENVELOPE_TAG.match(text):
                raise encrypted_without_key(run_id, seq) from None
        return journal


def entry_codec(encryption: JournalEncryption | None) -> EntryCodec:
    if encryption is None:
        return PlaintextEntries()
    if not isinstance(encryption, JournalEncryption):
        raise TypeError(
            "encryption must be a JournalEncryption or None, got "
            f"{type(encryption).__name__}"
        )
    try:
        from hawser_agents.stores.journal_cipher import SealedEntries
    except ModuleNotFoundError as missing:
        if not _is_cryptography(missing.name):
            raise
        raise ImportError(
            "journal encryption needs the cryptography package: "
            "pip install 'hawser-agents[encryption]'"
        ) from missing
    return SealedEntries(encryption)


def _is_cryptography(module: str | None) -> bool:
    return module is not None and (
        module == CRYPTOGRAPHY_PACKAGE or module.startswith(f"{CRYPTOGRAPHY_PACKAGE}.")
    )


def _entry(run_id: str, seq: int) -> str:
    return f"run {run_id!r} entry {seq}"


def encrypted_without_key(run_id: str, seq: int) -> JournalKeyMissing:
    return JournalKeyMissing(
        f"{_entry(run_id, seq)} is encrypted and the store has no journal key"
    )


def key_not_configured(run_id: str, seq: int, kid: str) -> JournalKeyMissing:
    return JournalKeyMissing(
        f"{_entry(run_id, seq)} is sealed with journal key {kid}, which is not configured"
    )


def failed_authentication(run_id: str, seq: int) -> JournalTampered:
    return JournalTampered(f"{_entry(run_id, seq)} failed authentication")


def seal_cap_reached(run_id: str, seq: int, cap: int) -> JournalSealCap:
    return JournalSealCap(
        f"{_entry(run_id, seq)} is past the seal cap of {cap} entries per run key; "
        "start a new run"
    )


def run_binding_unreadable(run_id: str) -> JournalTampered:
    return JournalTampered(
        f"{_entry(run_id, 0)} has a run row parent or journal version "
        "that cannot be authenticated"
    )


def older_envelope_after_newer(run_id: str, seq: int) -> JournalTampered:
    return JournalTampered(
        f"{_entry(run_id, seq)} is sealed in format hae1 after an entry in format hae2"
    )


def not_an_encrypted_entry(run_id: str, seq: int) -> JournalTampered:
    return JournalTampered(f"{_entry(run_id, seq)} is not a valid encrypted entry")


def plaintext_refused(run_id: str, seq: int) -> JournalTampered:
    return JournalTampered(
        f"{_entry(run_id, seq)} is plaintext and the store requires encrypted entries "
        "(allow_plaintext_rows)"
    )


def plaintext_after_encrypted(run_id: str, seq: int) -> JournalTampered:
    return JournalTampered(
        f"{_entry(run_id, seq)} is plaintext after an encrypted entry"
    )


def newer_envelope(run_id: str, seq: int, tag: str) -> JournalIncompatible:
    return JournalIncompatible(
        f"{_entry(run_id, seq)} uses journal encryption format {tag}, "
        "newer than this release reads"
    )
