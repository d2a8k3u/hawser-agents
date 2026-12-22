import base64
import hashlib
import os
import re
from collections.abc import Sequence
from dataclasses import replace

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from hawser_agents.stores.contract import Journal
from hawser_agents.stores.encryption import (
    ENVELOPE_TAG,
    JournalEncryption,
    failed_authentication,
    key_not_configured,
    newer_envelope,
    not_an_encrypted_entry,
    plaintext_after_encrypted,
    plaintext_refused,
)

ENVELOPE_V1 = "hae1"
ENVELOPE_V1_START = f"{ENVELOPE_V1}:"
PLAINTEXT_START = "{"
KEY_ID_INFO = b"hawser-agents journal key id v1"
RUN_KEY_INFO = b"hawser-agents journal run key v1"
KEY_ID_BYTES = 8
RUN_KEY_BYTES = 32
NONCE_BYTES = 12
TAG_BYTES = 16
SEQ_BYTES = 8
LENGTH_PREFIX_BYTES = 4
KEY_ID_HEX_CHARS = 2 * KEY_ID_BYTES
KEY_ID = re.compile(rf"[0-9a-f]{{{KEY_ID_HEX_CHARS}}}")
KEY_ID_START = len(ENVELOPE_V1_START)
KEY_ID_END = KEY_ID_START + KEY_ID_HEX_CHARS
PAYLOAD_START = KEY_ID_END + len(":")


def key_id(key: bytes) -> str:
    return _derived(key, KEY_ID_INFO, KEY_ID_BYTES).hex()


def run_scope(tenant: str, run_id: str) -> bytes:
    return hashlib.sha256(_length_prefixed(tenant) + _length_prefixed(run_id)).digest()


def run_key(key: bytes, run_scope: bytes) -> bytes:
    return _derived(key, RUN_KEY_INFO + run_scope, RUN_KEY_BYTES)


def seal_entry(
    cipher: AESGCM,
    kid: str,
    tenant: str,
    run_id: str,
    seq: int,
    nonce: bytes,
    entry: str,
) -> str:
    sealed = cipher.encrypt(
        nonce, entry.encode("utf-8"), _associated_data(kid, tenant, run_id, seq)
    )
    payload = base64.b64encode(nonce + sealed).decode("ascii")
    return f"{ENVELOPE_V1_START}{kid}:{payload}"


def open_entry(
    cipher: AESGCM, kid: str, tenant: str, run_id: str, seq: int, text: str
) -> str:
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
            sealed[:NONCE_BYTES],
            sealed[NONCE_BYTES:],
            _associated_data(kid, tenant, run_id, seq),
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

    def seal(
        self, tenant: str, run_id: str, first_seq: int, entries: Sequence[str]
    ) -> tuple[str, ...]:
        kid = self._current.kid
        cipher = self._current.run_cipher(tenant, run_id)
        return tuple(
            seal_entry(
                cipher,
                kid,
                tenant,
                run_id,
                first_seq + index,
                os.urandom(NONCE_BYTES),
                entry,
            )
            for index, entry in enumerate(entries)
        )

    def open(self, tenant: str, run_id: str, journal: Journal) -> Journal:
        ciphers: dict[str, AESGCM] = {}
        opened: list[str] = []
        only_plaintext_so_far = True
        for seq, text in enumerate(journal.entries):
            if text.startswith(PLAINTEXT_START):
                if not self._allow_plaintext_rows:
                    raise plaintext_refused(run_id, seq) from None
                if not only_plaintext_so_far:
                    raise plaintext_after_encrypted(run_id, seq) from None
                opened.append(text)
                continue
            only_plaintext_so_far = False
            kid = _sealing_key_id(run_id, seq, text)
            cipher = ciphers.get(kid)
            if cipher is None:
                journal_key = self._ring.get(kid)
                if journal_key is None:
                    raise key_not_configured(run_id, seq, kid) from None
                cipher = ciphers[kid] = journal_key.run_cipher(tenant, run_id)
            opened.append(open_entry(cipher, kid, tenant, run_id, seq, text))
        return replace(journal, entries=tuple(opened))


def _sealing_key_id(run_id: str, seq: int, text: str) -> str:
    if not text.startswith(ENVELOPE_V1_START):
        if ENVELOPE_TAG.match(text):
            raise newer_envelope(run_id, seq, text.partition(":")[0])
        raise not_an_encrypted_entry(run_id, seq) from None
    kid = text[KEY_ID_START:KEY_ID_END]
    if not KEY_ID.fullmatch(kid) or text[KEY_ID_END:PAYLOAD_START] != ":":
        raise not_an_encrypted_entry(run_id, seq) from None
    return kid


def _derived(key: bytes, info: bytes, length: int) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=length, salt=None, info=info).derive(
        key
    )


def _length_prefixed(text: str) -> bytes:
    encoded = text.encode("utf-8")
    return len(encoded).to_bytes(LENGTH_PREFIX_BYTES, "big") + encoded


def _associated_data(kid: str, tenant: str, run_id: str, seq: int) -> bytes:
    return b"".join(
        (
            ENVELOPE_V1.encode("ascii"),
            bytes.fromhex(kid),
            _length_prefixed(tenant),
            _length_prefixed(run_id),
            seq.to_bytes(SEQ_BYTES, "big"),
        )
    )
