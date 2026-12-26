import base64
import hashlib
import hmac
import json
import os
import re
import subprocess
import sys
import traceback
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from hawser_agents.errors import (
    JournalError,
    JournalKeyMissing,
    JournalSealCap,
    JournalTampered,
)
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
JOURNAL_VERSION = 1
PARENT = Parent(run_id="parent-run", effect=4)
CHILD_OF_MINUS_1 = Parent(run_id="parent-run", effect=-1)
SEAL_CAP = 2**30
PAST_SEAL_CAP = (
    "run 'run-1' entry 1073741824 is past the seal cap of 1073741824 entries "
    "per run key; start a new run"
)
UNREADABLE_RUN_BINDING = (
    "run 'run-1' entry 0 has a run row parent or journal version "
    "that cannot be authenticated"
)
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


def journal_of(
    rows: Sequence[str],
    *,
    closed: bool = False,
    journal_version: int = JOURNAL_VERSION,
    parent: Parent | None = None,
) -> Journal:
    return Journal(
        entries=tuple(rows),
        epoch=3,
        journal_version=journal_version,
        closed=closed,
        parent=parent,
    )


def parent_of(link: dict[str, Any] | None) -> Parent | None:
    if link is None:
        return None
    return Parent(run_id=link["run_id"], effect=link["effect"])


def stored_journal(case: dict[str, Any]) -> Journal:
    return journal_of(
        case["rows"],
        closed=case.get("closed", False),
        journal_version=case.get("journal_version", JOURNAL_VERSION),
        parent=parent_of(case.get("parent")),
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
        opened = codec.open(case["tenant"], case["run_id"], stored_journal(case))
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


def spec_associated_data(case: dict[str, Any], kid: bytes, scope: bytes) -> bytes:
    envelope: str = case.get("envelope", "hae1")
    seq: int = case["seq"]
    fields = [envelope.encode("ascii"), kid, scope, seq.to_bytes(8, "big")]
    if envelope == "hae2":
        fields.append(b"\x01" if case["final"] else b"\x00")
        fields.extend(spec_run_binding(case.get("binding")))
    return b"".join(fields)


def spec_run_binding(binding: dict[str, Any] | None) -> list[bytes]:
    if binding is None:
        return []
    journal_version: int = binding["journal_version"]
    parent: dict[str, Any] | None = binding["parent"]
    if parent is None:
        return [journal_version.to_bytes(8, "big"), b"\x00"]
    effect: int = parent["effect"]
    return [
        journal_version.to_bytes(8, "big"),
        b"\x01",
        length_prefixed(parent["run_id"]),
        effect.to_bytes(8, "big"),
    ]


def entry_aad(case: dict[str, Any], kid: str) -> journal_cipher.EntryAad:
    binding = case.get("binding")
    return journal_cipher.EntryAad(
        envelope=case.get("envelope", "hae1"),
        kid=kid,
        tenant=case["tenant"],
        run_id=case["run_id"],
        seq=case["seq"],
        final=case.get("final", False),
        binding=None
        if binding is None
        else journal_cipher.RunBinding(
            binding["journal_version"], parent_of(binding["parent"])
        ),
    )


def new_run(
    codec: EntryCodec,
    entries: Sequence[str] = ENTRIES,
    *,
    tenant: str = TENANT,
    run_id: str = RUN,
    parent: Parent | None = None,
    closes: bool = False,
) -> tuple[str, ...]:
    return codec.seal_new_run(tenant, run_id, entries, JOURNAL_VERSION, parent, closes)


@pytest.mark.parametrize(
    "case", VECTORS["seal_cases"], ids=lambda case: str(case["name"])
)
def test_seal_cases_reproduce_vector_text(case: dict[str, Any]) -> None:
    key = KEYS[case["key"]]
    tenant, run_id = case["tenant"], case["run_id"]

    kid = journal_cipher.key_id(key)
    run_key = journal_cipher.run_key(key, journal_cipher.run_scope(tenant, run_id))
    cipher = AESGCM(run_key)
    aad = entry_aad(case, kid)
    text = journal_cipher.seal_entry(
        cipher, aad, bytes.fromhex(case["nonce"]), case["entry"]
    )

    assert (kid, run_key.hex(), text) == (case["kid"], case["run_key"], case["text"])
    assert journal_cipher.open_entry(cipher, aad, text) == case["entry"]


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
        nonce, ciphertext, spec_associated_data(case, kid, scope)
    )

    assert (tag, sealed_kid, kid.hex(), run_key.hex(), nonce.hex(), entry) == (
        case.get("envelope", "hae1"),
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


def test_seal_cap_matches_vectors() -> None:
    assert journal_cipher.SEAL_CAP_ENTRIES == VECTORS["seal_cap_entries"] == SEAL_CAP


def test_seal_below_cap_and_at_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    codec = codec_of(["k1"])
    nonce_draws: list[int] = []
    draw = os.urandom

    def counted_urandom(size: int) -> bytes:
        nonce_draws.append(size)
        return draw(size)

    monkeypatch.setattr(os, "urandom", counted_urandom)
    below_cap = codec.seal_append(TENANT, RUN, SEAL_CAP - 1, ENTRIES[:1], closes=False)
    refusals = []
    for first_seq, entries in ((SEAL_CAP, ENTRIES[:1]), (SEAL_CAP - 1, ENTRIES[:2])):
        with pytest.raises(JournalSealCap) as raised:
            codec.seal_append(TENANT, RUN, first_seq, entries, closes=False)
        refusals.append(str(raised.value))

    assert [text[:PAYLOAD_START] for text in below_cap] == [f"hae2:{KIDS['k1']}:"]
    assert refusals == [PAST_SEAL_CAP] * 2
    assert nonce_draws == [NONCE_BYTES]


@pytest.mark.parametrize("ring", [[], ["k1"]], ids=["plaintext", "sealed"])
def test_seal_append_at_seq_0_is_a_defect(ring: list[str]) -> None:
    with pytest.raises(ValueError) as raised:
        codec_of(ring).seal_append(TENANT, RUN, 0, ENTRIES, closes=False)

    assert str(raised.value) == (
        "an append to run 'run-1' starts at entry 1 or later, got entry 0"
    )


HAE1_BINDS_NO_RUN_ROW = "an hae1 entry binds neither a final flag nor a run row"
HAE2_BINDS_RUN_ROW_AT_ENTRY_0 = "an hae2 entry binds the run row at entry 0 only"
BINDING_OUTSIDE_U64 = (
    "a bound journal version or parent effect is outside 64 unsigned bits"
)


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"envelope": "hae1", "binding": None, "final": True}, HAE1_BINDS_NO_RUN_ROW),
        ({"envelope": "hae1"}, HAE1_BINDS_NO_RUN_ROW),
        ({"binding": None}, HAE2_BINDS_RUN_ROW_AT_ENTRY_0),
        ({"seq": 3}, HAE2_BINDS_RUN_ROW_AT_ENTRY_0),
        ({"envelope": "hae3"}, "journal encryption format hae3 is not sealed or read"),
        ({"binding": journal_cipher.RunBinding(2**64, None)}, BINDING_OUTSIDE_U64),
        (
            {"binding": journal_cipher.RunBinding(1, CHILD_OF_MINUS_1)},
            BINDING_OUTSIDE_U64,
        ),
    ],
    ids=[
        "hae1 final",
        "hae1 binding",
        "hae2 seq 0 without binding",
        "hae2 seq 3 with binding",
        "unknown envelope",
        "journal version 2**64",
        "parent effect -1",
    ],
)
def test_associated_data_refuses_inconsistent_aad(
    changes: dict[str, Any], message: str
) -> None:
    root_entry = journal_cipher.EntryAad(
        envelope="hae2",
        kid=KIDS["k1"],
        tenant=TENANT,
        run_id=RUN,
        seq=0,
        final=False,
        binding=journal_cipher.RunBinding(JOURNAL_VERSION, None),
    )

    with pytest.raises(ValueError) as raised:
        journal_cipher.associated_data(replace(root_entry, **changes))

    assert str(raised.value) == message


@pytest.mark.parametrize("closes", [True, False], ids=["closed", "open"])
@pytest.mark.parametrize("parent", [None, PARENT], ids=["root", "child"])
def test_new_run_round_trips_final_and_binding(
    closes: bool, parent: Parent | None
) -> None:
    codec = codec_of(["k1"])
    stored = journal_of(
        new_run(codec, parent=parent, closes=closes), closed=closes, parent=parent
    )

    assert codec.open(TENANT, RUN, stored) == replace(stored, entries=ENTRIES)
    with pytest.raises(JournalTampered) as raised:
        codec.open(TENANT, RUN, replace(stored, closed=not closes))
    assert str(raised.value) == "run 'run-1' entry 2 failed authentication"


@pytest.mark.parametrize(
    ("row", "message"),
    [
        ({"journal_version": -1}, UNREADABLE_RUN_BINDING),
        ({"parent": CHILD_OF_MINUS_1}, UNREADABLE_RUN_BINDING),
        ({"parent": Parent("parent-run", 2**64)}, UNREADABLE_RUN_BINDING),
        (
            {"parent": Parent("parent-run", 2**64 - 1)},
            "run 'run-1' entry 0 failed authentication",
        ),
    ],
    ids=["journal version -1", "effect -1", "effect 2**64", "effect 2**64 - 1"],
)
def test_unreadable_run_binding_is_tampered_at_seq_0(
    row: dict[str, Any], message: str
) -> None:
    codec = codec_of(["k1"])
    rows = new_run(codec, parent=PARENT)

    with pytest.raises(JournalTampered) as raised:
        codec.open(TENANT, RUN, journal_of(rows, **row))

    assert str(raised.value) == message


def test_new_error_texts_hold_no_key_material() -> None:
    codec = codec_of(["k1"])
    hae2_rows = new_run(codec)
    hae1_row = journal_cipher.seal_entry(
        AESGCM(journal_cipher.run_key(K1, journal_cipher.run_scope(TENANT, RUN))),
        journal_cipher.EntryAad("hae1", KIDS["k1"], TENANT, RUN, 1, False, None),
        bytes(NONCE_BYTES),
        ENTRIES[1],
    )
    refused: list[Callable[[], object]] = [
        lambda: codec.seal_append(TENANT, RUN, SEAL_CAP, ENTRIES, closes=False),
        lambda: codec.open(TENANT, RUN, journal_of(hae2_rows, journal_version=-1)),
        lambda: codec.open(TENANT, RUN, journal_of([hae2_rows[0], hae1_row])),
    ]
    messages = []
    for refuse in refused:
        with pytest.raises(JournalError) as raised:
            refuse()
        messages.append(str(raised.value))

    assert messages[2] == (
        "run 'run-1' entry 1 is sealed in format hae1 after an entry in format hae2"
    )
    assert not [
        leak
        for leak in (*key_material(), *ENTRIES, *hae2_rows, hae1_row)
        for message in messages
        if leak in message
    ]


def test_seal_draws_a_fresh_nonce_per_row() -> None:
    sealed = new_run(codec_of(["k1", "k2"]))

    assert [text[:PAYLOAD_START] for text in sealed] == [f"hae2:{KIDS['k1']}:"] * 3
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

    rows = new_run(first_key, five_entries)
    after_seal = len(derivations)
    first_key.open(TENANT, RUN, journal_of(rows))
    after_open = len(derivations)
    rows_of_two_keys = rows + both_keys.seal_append(
        TENANT, RUN, len(rows), five_entries, closes=False
    )
    before_mixed_open = len(derivations)
    both_keys.open(TENANT, RUN, journal_of(rows_of_two_keys))

    assert (
        after_seal,
        after_open - after_seal,
        len(derivations) - before_mixed_open,
    ) == (1, 1, 2)


def test_rotation_ring_opens_rows_of_earlier_keys() -> None:
    before_rotation, after_rotation = codec_of(["k1"]), codec_of(["k2", "k1"])
    rows = new_run(before_rotation, ENTRIES[:2]) + after_rotation.seal_append(
        TENANT, RUN, 2, ENTRIES[2:], closes=False
    )

    assert after_rotation.open(TENANT, RUN, journal_of(rows)) == journal_of(ENTRIES)
    assert rows[2].startswith(f"hae2:{KIDS['k2']}:")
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
        codec.open(case["tenant"], case["run_id"], stored_journal(case))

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
        lambda codec: new_run(codec, tenant=UNENCODABLE),
        lambda codec: new_run(codec, run_id=UNENCODABLE),
        lambda codec: codec.open(UNENCODABLE, RUN, journal_of(new_run(codec))),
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

    [sealed] = new_run(codec_of(["k1"]), [entry])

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
