import base64
import hashlib
import hmac
import json
import re
import subprocess
import sys
import traceback
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from hawser_agents.errors import JournalError, JournalKeyMissing, JournalTampered
from hawser_agents.stores import journal_cipher
from hawser_agents.stores.contract import Journal, Parent
from hawser_agents.stores.encryption import (
    EntryCodec,
    JournalEncryption,
    entry_codec,
)

VECTORS = json.loads(
    (
        Path(__file__).resolve().parents[3]
        / "conformance"
        / "encryption"
        / "vectors.json"
    ).read_text(encoding="utf-8")
)
KEYS = {name: bytes.fromhex(key) for name, key in VECTORS["keys"].items()}
K1 = KEYS["k1"]
K2 = KEYS["k2"]
KIDS = {case["key"]: case["kid"] for case in VECTORS["seal_cases"]}
RUN_KEYS = [bytes.fromhex(case["run_key"]) for case in VECTORS["seal_cases"]]
FAILING_OPEN_CASES = [
    case for case in VECTORS["open_cases"] if "error" in case["expect"]
]
TENANT = "tenant-a"
RUN = "run-1"
ENTRIES = ('{"kind":"start"}', '{"kind":"note","text":"café"}', '{"kind":"end"}')
PAYLOAD_START = len("hae1:") + 16 + len(":")
NONCE_BYTES = 12
NEEDS_CRYPTOGRAPHY = (
    "journal encryption needs the cryptography package: "
    "pip install 'hawser-agents[encryption]'"
)
WITHOUT_CRYPTOGRAPHY = """
import sys


class NoCryptography:
    def find_spec(self, name, path=None, target=None):
        if name == "cryptography" or name.startswith("cryptography."):
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None


sys.meta_path.insert(0, NoCryptography())

import hawser_agents
from hawser_agents.stores.encryption import JournalEncryption, entry_codec

entry_codec(None)
print("cryptography" in sys.modules)
try:
    entry_codec(JournalEncryption([bytes(32)]))
except ImportError as error:
    print(type(error).__name__)
    print(error)
"""


def key_material() -> list[str]:
    return [
        shape
        for secret in (*KEYS.values(), *RUN_KEYS)
        for shape in (secret.hex(), repr(secret))
    ]


def nonce_of(text: str) -> bytes:
    return base64.b64decode(text[PAYLOAD_START:], validate=True)[:NONCE_BYTES]


def journal_of(rows: Sequence[str]) -> Journal:
    return Journal(
        entries=tuple(rows),
        epoch=3,
        journal_version=2,
        closed=True,
        parent=Parent(run_id="parent-run", effect=4),
    )


def codec_of(ring: Sequence[str], allow_plaintext_rows: bool = False) -> EntryCodec:
    if not ring:
        return entry_codec(None)
    return entry_codec(
        JournalEncryption([KEYS[name] for name in ring], allow_plaintext_rows)
    )


def open_outcome(case: dict[str, Any]) -> dict[str, Any]:
    codec = codec_of(case["ring"], case["allow_plaintext_rows"])
    try:
        opened = codec.open(case["tenant"], case["run_id"], journal_of(case["rows"]))
    except JournalError as error:
        named_entry = re.search(r" entry (\d+) ", str(error))
        assert named_entry is not None, str(error)
        return {"error": type(error).__name__, "seq": int(named_entry.group(1))}
    return {"entries": list(opened.entries)}


def hkdf_sha256(key: bytes, info: bytes, length: int) -> bytes:
    extracted = hmac.new(bytes(hashlib.sha256().digest_size), key, "sha256").digest()
    return hmac.new(extracted, info + b"\x01", "sha256").digest()[:length]


def length_prefixed(text: str) -> bytes:
    encoded = text.encode("utf-8")
    return len(encoded).to_bytes(4, "big") + encoded


@pytest.mark.parametrize(
    "case", VECTORS["seal_cases"], ids=lambda case: str(case["name"])
)
def test_seal_cases_reproduce_vector_text(case: dict[str, Any]) -> None:
    key = KEYS[case["key"]]
    tenant, run_id, seq = case["tenant"], case["run_id"], case["seq"]

    kid = journal_cipher.key_id(key)
    run_key = journal_cipher.run_key(key, journal_cipher.run_scope(tenant, run_id))
    cipher = AESGCM(run_key)
    text = journal_cipher.seal_entry(
        cipher, kid, tenant, run_id, seq, bytes.fromhex(case["nonce"]), case["entry"]
    )

    assert (kid, run_key.hex(), text) == (case["kid"], case["run_key"], case["text"])
    assert (
        journal_cipher.open_entry(cipher, kid, tenant, run_id, seq, text)
        == case["entry"]
    )


@pytest.mark.parametrize(
    "case", VECTORS["seal_cases"], ids=lambda case: str(case["name"])
)
def test_vectors_follow_spec_independently(case: dict[str, Any]) -> None:
    key = KEYS[case["key"]]
    scope = length_prefixed(case["tenant"]) + length_prefixed(case["run_id"])
    kid = hkdf_sha256(key, b"hawser-agents journal key id v1", 8)
    run_key = hkdf_sha256(
        key, b"hawser-agents journal run key v1" + hashlib.sha256(scope).digest(), 32
    )
    tag, sealed_kid, payload = case["text"].split(":")
    sealed = base64.b64decode(payload, validate=True)
    nonce, ciphertext = sealed[:12], sealed[12:]

    entry = AESGCM(run_key).decrypt(
        nonce, ciphertext, b"hae1" + kid + scope + case["seq"].to_bytes(8, "big")
    )

    assert (tag, sealed_kid, kid.hex(), run_key.hex(), nonce.hex(), entry) == (
        "hae1",
        case["kid"],
        case["kid"],
        case["run_key"],
        case["nonce"],
        case["entry"].encode("utf-8"),
    )


@pytest.mark.parametrize(
    "case", VECTORS["open_cases"], ids=lambda case: str(case["name"])
)
def test_open_cases_match_vectors(case: dict[str, Any]) -> None:
    assert open_outcome(case) == case["expect"]


def test_seal_draws_a_fresh_nonce_per_row() -> None:
    sealed = codec_of(["k1", "k2"]).seal(TENANT, RUN, 0, ENTRIES)

    assert [text[:PAYLOAD_START] for text in sealed] == [f"hae1:{KIDS['k1']}:"] * 3
    assert len({nonce_of(text) for text in sealed}) == 3


def test_one_run_key_derivation_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
    derivations: list[bytes] = []
    derive = journal_cipher.run_key

    def counted_run_key(key: bytes, run_scope: bytes) -> bytes:
        derivations.append(run_scope)
        return derive(key, run_scope)

    monkeypatch.setattr(journal_cipher, "run_key", counted_run_key)
    first_key, both_keys = codec_of(["k1"]), codec_of(["k2", "k1"])
    five_entries = ENTRIES + ENTRIES[:2]

    rows = first_key.seal(TENANT, RUN, 0, five_entries)
    after_seal = len(derivations)
    first_key.open(TENANT, RUN, journal_of(rows))
    after_open = len(derivations)
    rows_of_two_keys = rows + both_keys.seal(TENANT, RUN, len(rows), five_entries)
    before_mixed_open = len(derivations)
    both_keys.open(TENANT, RUN, journal_of(rows_of_two_keys))

    assert (
        after_seal,
        after_open - after_seal,
        len(derivations) - before_mixed_open,
    ) == (1, 1, 2)


def test_rotation_ring_opens_rows_of_earlier_keys() -> None:
    before_rotation, after_rotation = codec_of(["k1"]), codec_of(["k2", "k1"])
    rows = before_rotation.seal(TENANT, RUN, 0, ENTRIES[:2]) + after_rotation.seal(
        TENANT, RUN, 2, ENTRIES[2:]
    )

    assert after_rotation.open(TENANT, RUN, journal_of(rows)) == journal_of(ENTRIES)
    assert rows[2].startswith(f"hae1:{KIDS['k2']}:")
    with pytest.raises(JournalKeyMissing) as raised:
        codec_of(["k2"]).open(TENANT, RUN, journal_of(rows))
    assert str(raised.value) == (
        f"run 'run-1' entry 0 is sealed with journal key {KIDS['k1']}, "
        "which is not configured"
    )


@pytest.mark.parametrize("case", FAILING_OPEN_CASES, ids=lambda case: str(case["name"]))
def test_key_missing_and_tampered_messages_hold_no_key_material(
    case: dict[str, Any],
) -> None:
    codec = codec_of(case["ring"], case["allow_plaintext_rows"])

    with pytest.raises(JournalError) as raised:
        codec.open(case["tenant"], case["run_id"], journal_of(case["rows"]))

    message = str(raised.value)
    assert not [leak for leak in (*key_material(), *case["rows"]) if leak in message]


def test_tampered_open_traceback_holds_no_key_material() -> None:
    case = next(
        case for case in FAILING_OPEN_CASES if case["name"] == "payload bit flipped"
    )
    codec = codec_of(case["ring"])

    with pytest.raises(JournalTampered) as raised:
        codec.open(case["tenant"], case["run_id"], journal_of(case["rows"]))

    tampered = raised.value
    shown = "".join(
        line
        for error in (tampered, tampered.__context__, tampered.__cause__)
        if error is not None
        for line in traceback.TracebackException.from_exception(
            error, capture_locals=True
        ).format()
    )
    assert "in open_entry" in shown
    assert not [shape for shape in key_material() if shape in shown]


UNENCODABLE = "\ud800"


@pytest.mark.parametrize(
    "use_codec",
    [
        lambda codec: codec.seal(UNENCODABLE, RUN, 0, ENTRIES),
        lambda codec: codec.seal(TENANT, UNENCODABLE, 0, ENTRIES),
        lambda codec: codec.open(
            UNENCODABLE, RUN, journal_of(codec.seal(TENANT, RUN, 0, ENTRIES))
        ),
    ],
    ids=["seal tenant", "seal run id", "open tenant"],
)
def test_unencodable_scope_traceback_holds_no_key_material(
    use_codec: Any,
) -> None:
    with pytest.raises(UnicodeEncodeError) as raised:
        use_codec(codec_of(["k1", "k2"]))

    shown = "".join(
        traceback.TracebackException.from_exception(
            raised.value, capture_locals=True
        ).format()
    )
    assert "in _length_prefixed" in shown
    assert not [shape for shape in key_material() if shape in shown]


def test_distinct_keys_with_one_key_id_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(journal_cipher, "key_id", lambda key: "0" * 16)

    with pytest.raises(ValueError) as raised:
        codec_of(["k1", "k2"])

    assert str(raised.value) == "journal key 1 has the key id of journal key 0"


@pytest.mark.parametrize("entry_bytes", [1, 4096])
def test_sealed_size_stays_within_budget(entry_bytes: int) -> None:
    entry = "{" * entry_bytes

    [sealed] = codec_of(["k1"]).seal(TENANT, RUN, 0, [entry])

    assert len(sealed) <= entry_bytes * 4 / 3 + 80


@pytest.mark.parametrize(
    ("keys", "allow_plaintext_rows", "error", "message"),
    [
        ([bytes(31)], False, ValueError, "journal key 0 must be 32 bytes"),
        ([K1, bytes(33)], False, ValueError, "journal key 1 must be 32 bytes"),
        ([], False, ValueError, "journal keys must hold at least one key"),
        ([K1, K2, K1], False, ValueError, "journal key 2 repeats journal key 0"),
        ([K1, K2.hex()], False, TypeError, "journal key 1 must be bytes, got str"),
        (
            [bytearray(K1)],
            False,
            TypeError,
            "journal key 0 must be bytes, got bytearray",
        ),
        (
            K1,
            False,
            TypeError,
            "journal keys must be a list or tuple of bytes, got bytes",
        ),
        ([K1], "yes", TypeError, "allow_plaintext_rows must be a bool, got str"),
    ],
    ids=[
        "31 bytes",
        "33 bytes",
        "no keys",
        "repeated key",
        "str key",
        "bytearray key",
        "keys as bytes",
        "flag as str",
    ],
)
def test_journal_encryption_rejects_bad_keys(
    keys: Any, allow_plaintext_rows: Any, error: type[Exception], message: str
) -> None:
    with pytest.raises(error) as raised:
        JournalEncryption(keys, allow_plaintext_rows)

    assert str(raised.value) == message


def test_journal_encryption_stores_its_own_keys_and_hides_them() -> None:
    keys = [K1, K2]

    encryption = JournalEncryption(keys, allow_plaintext_rows=True)
    keys.clear()

    assert encryption.keys == (K1, K2)
    assert not [shape for shape in key_material() if shape in repr(encryption)]


def test_entry_codec_rejects_non_config() -> None:
    not_a_config: Any = {"keys": [K1]}

    with pytest.raises(TypeError) as raised:
        entry_codec(not_a_config)

    assert (
        str(raised.value) == "encryption must be a JournalEncryption or None, got dict"
    )


def test_without_cryptography_package() -> None:
    ran = subprocess.run(
        [sys.executable, "-c", WITHOUT_CRYPTOGRAPHY],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert (ran.returncode, ran.stdout.splitlines(), ran.stderr) == (
        0,
        ["False", "ImportError", NEEDS_CRYPTOGRAPHY],
        "",
    )
