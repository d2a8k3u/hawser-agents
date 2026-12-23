import base64
import hashlib
import os
import re
from collections.abc import Sequence
from dataclasses import dataclass, replace

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from hawser_agents.stores.contract import (
    Journal,
    Parent,
    is_whole_number,
    require_appended_seq,
)
from hawser_agents.stores.encryption import (
    ENVELOPE_TAG,
    JournalEncryption,
    failed_authentication,
    key_not_configured,
    newer_envelope,
    not_an_encrypted_entry,
    older_envelope_after_newer,
    plaintext_after_encrypted,
    plaintext_refused,
    run_binding_unreadable,
    seal_cap_reached,
)

ENVELOPE_V1 = "hae1"
ENVELOPE_V2 = "hae2"
READ_ENVELOPES = (ENVELOPE_V1, ENVELOPE_V2)
SEAL_CAP_ENTRIES = 2**30
PLAINTEXT_START = "{"
KEY_ID_INFO = b"hawser-agents journal key id v1"
RUN_KEY_INFO = b"hawser-agents journal run key v1"
KEY_ID_BYTES = 8
RUN_KEY_BYTES = 32
NONCE_BYTES = 12
TAG_BYTES = 16
U64_BYTES = 8
U64_VALUES = 2**64
LENGTH_PREFIX_BYTES = 4
NOT_FINAL = b"\x00"
FINAL = b"\x01"
ROOT_RUN = b"\x00"
CHILD_RUN = b"\x01"
KEY_ID_HEX_CHARS = 2 * KEY_ID_BYTES
KEY_ID = re.compile(rf"[0-9a-f]{{{KEY_ID_HEX_CHARS}}}")
ENVELOPE_CHARS = len(ENVELOPE_V2)
KEY_ID_START = ENVELOPE_CHARS + len(":")
KEY_ID_END = KEY_ID_START + KEY_ID_HEX_CHARS
PAYLOAD_START = KEY_ID_END + len(":")


@dataclass(frozen=True)
class RunBinding:
    journal_version: int
    parent: Parent | None


@dataclass(frozen=True)
class EntryAad:
    envelope: str
    kid: str
    tenant: str
    run_id: str
    seq: int
    final: bool
    binding: RunBinding | None


def key_id(key: bytes) -> str:
    return _derived(key, KEY_ID_INFO, KEY_ID_BYTES).hex()


def run_scope(tenant: str, run_id: str) -> bytes:
    return hashlib.sha256(_length_prefixed(tenant) + _length_prefixed(run_id)).digest()


def run_key(key: bytes, run_scope: bytes) -> bytes:
    return _derived(key, RUN_KEY_INFO + run_scope, RUN_KEY_BYTES)


def associated_data(aad: EntryAad) -> bytes:
    entry = b"".join(
        (
            aad.envelope.encode("ascii"),
            bytes.fromhex(aad.kid),
            _length_prefixed(aad.tenant),
            _length_prefixed(aad.run_id),
            _u64(aad.seq),
        )
    )
    if aad.envelope == ENVELOPE_V1:
        if aad.final or aad.binding is not None:
            raise ValueError("an hae1 entry binds neither a final flag nor a run row")
        return entry
    if aad.envelope != ENVELOPE_V2:
        raise ValueError(
            f"journal encryption format {aad.envelope} is not sealed or read"
        )
    if (aad.binding is not None) != (aad.seq == 0):
        raise ValueError("an hae2 entry binds the run row at entry 0 only")
    final = FINAL if aad.final else NOT_FINAL
    if aad.binding is None:
        return entry + final
    return entry + final + _run_binding(aad.binding)


def seal_entry(cipher: AESGCM, aad: EntryAad, nonce: bytes, entry: str) -> str:
    sealed = cipher.encrypt(nonce, entry.encode("utf-8"), associated_data(aad))
    payload = base64.b64encode(nonce + sealed).decode("ascii")
    return f"{aad.envelope}:{aad.kid}:{payload}"


def open_entry(cipher: AESGCM, aad: EntryAad, text: str) -> str:
    run_id, seq = aad.run_id, aad.seq
    payload = text[PAYLOAD_START:]
    try:
        sealed = base64.b64decode(payload, validate=True)
    except ValueError:
        raise not_an_encrypted_entry(run_id, seq) from None
    if (
        len(sealed) < NONCE_BYTES + TAG_BYTES
        or base64.b64encode(sealed).decode("ascii") != payload
    ):
        raise not_an_encrypted_entry(run_id, seq) from None
    try:
        entry = cipher.decrypt(
            sealed[:NONCE_BYTES], sealed[NONCE_BYTES:], associated_data(aad)
        )
    except InvalidTag:
        raise failed_authentication(run_id, seq) from None
    try:
        return entry.decode("utf-8")
    except UnicodeDecodeError:
        raise not_an_encrypted_entry(run_id, seq) from None


class _JournalKey:
    __slots__ = ("_key", "kid")

    def __init__(self, key: bytes) -> None:
        self.kid = key_id(key)
        self._key = key

    def __repr__(self) -> str:
        return f"JournalKey({self.kid})"

    def run_cipher(self, tenant: str, run_id: str) -> AESGCM:
        scope = run_scope(tenant, run_id)
        return AESGCM(run_key(self._key, scope))


class SealedEntries:
    def __init__(self, encryption: JournalEncryption) -> None:
        ring: dict[str, _JournalKey] = {}
        for position, key in enumerate(encryption.keys):
            journal_key = _JournalKey(key)
            if journal_key.kid in ring:
                raise ValueError(
                    f"journal key {position} has the key id of journal key "
                    f"{list(ring).index(journal_key.kid)}"
                )
            ring[journal_key.kid] = journal_key
        self._ring = ring
        self._current = next(iter(ring.values()))
        self._allow_plaintext_rows = encryption.allow_plaintext_rows

    def seal_new_run(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        parent: Parent | None,
        closes: bool,
    ) -> tuple[str, ...]:
        binding = RunBinding(journal_version, parent)
        return self._sealed(tenant, run_id, 0, entries, closes, binding)

    def seal_append(
        self,
        tenant: str,
        run_id: str,
        first_seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> tuple[str, ...]:
        require_appended_seq(run_id, first_seq)
        return self._sealed(tenant, run_id, first_seq, entries, closes, None)

    def open(self, tenant: str, run_id: str, journal: Journal) -> Journal:
        ciphers: dict[str, AESGCM] = {}
        opened: list[str] = []
        only_plaintext_so_far = True
        hae2_entry_seen = False
        for seq, text in enumerate(journal.entries):
            if text.startswith(PLAINTEXT_START):
                if not self._allow_plaintext_rows:
                    raise plaintext_refused(run_id, seq) from None
                if not only_plaintext_so_far:
                    raise plaintext_after_encrypted(run_id, seq) from None
                opened.append(text)
                continue
            only_plaintext_so_far = False
            envelope, kid = _envelope_and_key_id(run_id, seq, text)
            if envelope == ENVELOPE_V1 and hae2_entry_seen:
                raise older_envelope_after_newer(run_id, seq) from None
            hae2_entry_seen = envelope == ENVELOPE_V2
            cipher = ciphers.get(kid)
            if cipher is None:
                journal_key = self._ring.get(kid)
                if journal_key is None:
                    raise key_not_configured(run_id, seq, kid) from None
                cipher = ciphers[kid] = journal_key.run_cipher(tenant, run_id)
            aad = _stored_entry_aad(envelope, kid, tenant, run_id, seq, journal)
            opened.append(open_entry(cipher, aad, text))
        return replace(journal, entries=tuple(opened))

    def _sealed(
        self,
        tenant: str,
        run_id: str,
        first_seq: int,
        entries: Sequence[str],
        closes: bool,
        binding: RunBinding | None,
    ) -> tuple[str, ...]:
        last_seq = first_seq + len(entries) - 1
        if last_seq >= SEAL_CAP_ENTRIES:
            raise seal_cap_reached(
                run_id, max(first_seq, SEAL_CAP_ENTRIES), SEAL_CAP_ENTRIES
            )
        kid = self._current.kid
        cipher = self._current.run_cipher(tenant, run_id)
        return tuple(
            seal_entry(
                cipher,
                EntryAad(
                    envelope=ENVELOPE_V2,
                    kid=kid,
                    tenant=tenant,
                    run_id=run_id,
                    seq=seq,
                    final=closes and seq == last_seq,
                    binding=binding if seq == 0 else None,
                ),
                os.urandom(NONCE_BYTES),
                entry,
            )
            for seq, entry in enumerate(entries, first_seq)
        )


def _stored_entry_aad(
    envelope: str, kid: str, tenant: str, run_id: str, seq: int, journal: Journal
) -> EntryAad:
    if envelope == ENVELOPE_V1:
        return EntryAad(envelope, kid, tenant, run_id, seq, final=False, binding=None)
    final = journal.closed and seq == len(journal.entries) - 1
    if seq != 0:
        return EntryAad(envelope, kid, tenant, run_id, seq, final, binding=None)
    binding = RunBinding(journal.journal_version, journal.parent)
    if not _is_encodable(binding):
        raise run_binding_unreadable(run_id)
    return EntryAad(envelope, kid, tenant, run_id, seq, final, binding)


def _envelope_and_key_id(run_id: str, seq: int, text: str) -> tuple[str, str]:
    envelope = text[:ENVELOPE_CHARS]
    if envelope not in READ_ENVELOPES or text[ENVELOPE_CHARS:KEY_ID_START] != ":":
        if ENVELOPE_TAG.match(text):
            raise newer_envelope(run_id, seq, text.partition(":")[0])
        raise not_an_encrypted_entry(run_id, seq) from None
    kid = text[KEY_ID_START:KEY_ID_END]
    if not KEY_ID.fullmatch(kid) or text[KEY_ID_END:PAYLOAD_START] != ":":
        raise not_an_encrypted_entry(run_id, seq) from None
    return envelope, kid


def _derived(key: bytes, info: bytes, length: int) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=length, salt=None, info=info).derive(
        key
    )


def _length_prefixed(text: str) -> bytes:
    encoded = text.encode("utf-8")
    return len(encoded).to_bytes(LENGTH_PREFIX_BYTES, "big") + encoded


def _u64(value: int) -> bytes:
    return value.to_bytes(U64_BYTES, "big")


def _is_u64(value: int) -> bool:
    return is_whole_number(value) and 0 <= value < U64_VALUES


def _is_encodable(binding: RunBinding) -> bool:
    parent = binding.parent
    return _is_u64(binding.journal_version) and (
        parent is None or _is_u64(parent.effect)
    )


def _run_binding(binding: RunBinding) -> bytes:
    if not _is_encodable(binding):
        raise ValueError(
            "a bound journal version or parent effect is outside 64 unsigned bits"
        )
    journal_version = _u64(binding.journal_version)
    parent = binding.parent
    if parent is None:
        return journal_version + ROOT_RUN
    return b"".join(
        (
            journal_version,
            CHILD_RUN,
            _length_prefixed(parent.run_id),
            _u64(parent.effect),
        )
    )
