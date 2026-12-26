import nodeCrypto, { createCipheriv, createDecipheriv, createHash, hkdfSync } from "node:crypto";
import { readFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { inspect } from "node:util";

import { JournalIncompatible, JournalKeyMissing, JournalSealCap, JournalTampered } from "../src/errors.ts";
import { associatedData, entryCodec, SEAL_CAP_ENTRIES, type EntryAad } from "../src/stores/journal-cipher.ts";
import type { Journal, Parent, StoreOptions } from "../src/stores/store.ts";

const VECTORS = JSON.parse(
  readFileSync(new URL("../../../conformance/encryption/vectors.json", import.meta.url), "utf8"),
) as { readonly seal_cap_entries: number };
const JOURNAL_VERSION = 1;
const PARENT: Parent = { runId: "parent-run", effect: 4 };
const SEALED_PREFIX = "hae2:";
const KEY_BYTES = 32;
const NONCE_BYTES = 12;
const TAG_BYTES = 16;
const K1 = Uint8Array.from({ length: KEY_BYTES }, (_, position) => position);
const K2 = Uint8Array.from({ length: KEY_BYTES }, (_, position) => position + KEY_BYTES);
const TENANT = "tenant-ü-東京";
const RUN_ID = "r1";
const ENTRY = '{"type":"note","text":"café 東京 🚀"}';
const PADDED_ENTRY = "{1}";
const PLAINTEXT_ROW = '{"type":"plain"}';
const NO_SALT = new Uint8Array(0);
const BASE64_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const UNAUTHENTIC = "failed authentication";
const MALFORMED = "is not a valid encrypted entry";
const RUN_ROW_UNREADABLE = "has a run row parent or journal version that cannot be authenticated";
const PAST_SEAL_CAP = "entry 1073741824 is past the seal cap of 1073741824 entries per run key; start a new run";
const HAE1_BINDS_NOTHING = "an hae1 entry binds neither a final flag nor a run row";
const HAE2_BINDS_AT_ENTRY_0 = "an hae2 entry binds the run row at entry 0 only";

function lengthPrefixed(text: string): Buffer {
  const utf8 = Buffer.from(text, "utf8");
  const length = Buffer.alloc(4);
  length.writeUInt32BE(utf8.length);
  return Buffer.concat([length, utf8]);
}

function specKeyId(key: Uint8Array): string {
  return Buffer.from(hkdfSync("sha256", key, NO_SALT, "hawser-agents journal key id v1", 8)).toString("hex");
}

function specRunKey(key: Uint8Array, tenant: string, runId: string): Buffer {
  const scope = createHash("sha256").update(lengthPrefixed(tenant)).update(lengthPrefixed(runId)).digest();
  const info = Buffer.concat([Buffer.from("hawser-agents journal run key v1"), scope]);
  return Buffer.from(hkdfSync("sha256", key, NO_SALT, info, KEY_BYTES));
}

function specU64(value: bigint): Buffer {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(value);
  return bytes;
}

function specAad(envelope: string, kid: string, tenant: string, runId: string, seq: number): Buffer {
  return Buffer.concat([
    Buffer.from(envelope),
    Buffer.from(kid, "hex"),
    lengthPrefixed(tenant),
    lengthPrefixed(runId),
    specU64(BigInt(seq)),
  ]);
}

function specAadV2(kid: string, seq: number, final: boolean, binding: Buffer): Buffer {
  return Buffer.concat([specAad("hae2", kid, TENANT, RUN_ID, seq), Buffer.from([final ? 1 : 0]), binding]);
}

function specChildBinding(journalVersion: bigint, parentRunId: string, effect: bigint): Buffer {
  return Buffer.concat([specU64(journalVersion), Buffer.from([1]), lengthPrefixed(parentRunId), specU64(effect)]);
}

function specSealed(key: Uint8Array, envelope: string, aad: Buffer, plaintext: Buffer, tagBytes: number): string {
  const nonce = Buffer.alloc(NONCE_BYTES, 7);
  const cipher = createCipheriv("aes-256-gcm", specRunKey(key, TENANT, RUN_ID), nonce, { authTagLength: tagBytes });
  cipher.setAAD(aad);
  const payload = Buffer.concat([nonce, cipher.update(plaintext), cipher.final(), cipher.getAuthTag()]);
  return `${envelope}:${specKeyId(key)}:${payload.toString("base64")}`;
}

function specSeal(key: Uint8Array, seq: number, plaintext: Buffer, tagBytes: number): string {
  return specSealed(key, "hae1", specAad("hae1", specKeyId(key), TENANT, RUN_ID, seq), plaintext, tagBytes);
}

function payloadOf(sealed: string): Buffer {
  return Buffer.from(sealed.split(":")[2], "base64");
}

function nonceOf(sealed: string): string {
  return payloadOf(sealed).subarray(0, NONCE_BYTES).toString("hex");
}

function withPayload(sealed: string, change: (payload: Buffer) => Buffer): string {
  const [tag, kid] = sealed.split(":");
  return `${tag}:${kid}:${change(payloadOf(sealed)).toString("base64")}`;
}

function withFlippedCiphertextBit(payload: Buffer): Buffer {
  const flipped = Buffer.from(payload);
  flipped[NONCE_BYTES] ^= 1;
  return flipped;
}

function withPaddingBitSet(sealed: string): string {
  const lastDataChar = sealed.indexOf("=") - 1;
  const canonical = BASE64_ALPHABET.indexOf(sealed.charAt(lastDataChar));
  assert.ok(lastDataChar > 0 && canonical >= 0);
  return `${sealed.slice(0, lastDataChar)}${BASE64_ALPHABET.charAt(canonical + 1)}${sealed.slice(lastDataChar + 1)}`;
}

function withUppercaseKid(sealed: string): string {
  const kid = specKeyId(K1);
  assert.notEqual(kid.toUpperCase(), kid);
  return sealed.replace(kid, kid.toUpperCase());
}

function refusal(action: () => unknown): Error {
  let refused: unknown;
  assert.throws(action, (error: unknown) => {
    refused = error;
    return true;
  });
  assert.ok(refused instanceof Error);
  return refused;
}

type Opening = { readonly rows: readonly string[]; readonly tenant?: string; readonly runId?: string };

type Forgery = {
  readonly name: string;
  readonly forge: (first: string, second: string) => Opening;
  readonly seq: number;
  readonly problem: string;
};

const FORGERIES: readonly Forgery[] = [
  { name: "seq moved", forge: (first, second) => ({ rows: [second, first] }), seq: 0, problem: UNAUTHENTIC },
  { name: "run moved", forge: (first) => ({ rows: [first], runId: "r2" }), seq: 0, problem: UNAUTHENTIC },
  { name: "tenant moved", forge: (first) => ({ rows: [first], tenant: "other" }), seq: 0, problem: UNAUTHENTIC },
  {
    name: "kid swapped",
    forge: (first) => ({ rows: [first.replace(specKeyId(K1), specKeyId(K2))] }),
    seq: 0,
    problem: UNAUTHENTIC,
  },
  {
    name: "bit flip",
    forge: (first, second) => ({ rows: [first, withPayload(second, withFlippedCiphertextBit)] }),
    seq: 1,
    problem: UNAUTHENTIC,
  },
  {
    name: "tag cut 1 B",
    forge: (first) => ({ rows: [withPayload(first, (payload) => payload.subarray(0, payload.length - 1))] }),
    seq: 0,
    problem: UNAUTHENTIC,
  },
  {
    name: "non-canonical base64",
    forge: (first, second) => ({ rows: [first, withPaddingBitSet(second)] }),
    seq: 1,
    problem: MALFORMED,
  },
  { name: "junk after padding", forge: (first, second) => ({ rows: [first, `${second}!!`] }), seq: 1, problem: MALFORMED },
  {
    name: "non-ASCII in payload",
    forge: (first) => ({ rows: [`${first.slice(0, 40)}é${first.slice(40)}`] }),
    seq: 0,
    problem: MALFORMED,
  },
  {
    name: "non-ASCII in kid",
    forge: (first) => ({ rows: [`${SEALED_PREFIX}é${first.slice(SEALED_PREFIX.length + 1)}`] }),
    seq: 0,
    problem: MALFORMED,
  },
  { name: "uppercase kid", forge: (first) => ({ rows: [withUppercaseKid(first)] }), seq: 0, problem: MALFORMED },
  {
    name: "decoded under 28 B",
    forge: (first) => ({ rows: [withPayload(first, (payload) => payload.subarray(0, 27))] }),
    seq: 0,
    problem: MALFORMED,
  },
  {
    name: "version tag over 9 digits",
    forge: (first) => ({ rows: [first.replace(SEALED_PREFIX, "hae1234567890:")] }),
    seq: 0,
    problem: MALFORMED,
  },
  { name: "neither JSON nor envelope", forge: () => ({ rows: ["xyz"] }), seq: 0, problem: MALFORMED },
];

type RejectedEncryption = {
  readonly name: string;
  readonly encryption: unknown;
  readonly kind: ErrorConstructor;
  readonly message: string;
};

const NOT_AN_OBJECT = "encryption must be an object with a keys array";
const NOT_AN_ARRAY = "journal keys must be an array of Uint8Array";

const REJECTED_ENCRYPTIONS: readonly RejectedEncryption[] = [
  { name: "null", encryption: null, kind: TypeError, message: NOT_AN_OBJECT },
  { name: "bare key array", encryption: [K1], kind: TypeError, message: NOT_AN_OBJECT },
  { name: "bare key", encryption: Buffer.from(K1).toString("hex"), kind: TypeError, message: NOT_AN_OBJECT },
  { name: "no keys", encryption: {}, kind: TypeError, message: NOT_AN_ARRAY },
  { name: "one key in place of the array", encryption: { keys: K1 }, kind: TypeError, message: NOT_AN_ARRAY },
  {
    name: "hex text key",
    encryption: { keys: [K1, Buffer.from(K2).toString("hex")] },
    kind: TypeError,
    message: "journal key 1 must be a Uint8Array",
  },
  { name: "empty ring", encryption: { keys: [] }, kind: RangeError, message: "journal keys must hold at least one key" },
  {
    name: "31 B key",
    encryption: { keys: [K1.subarray(0, KEY_BYTES - 1)] },
    kind: RangeError,
    message: "journal key 0 must be 32 bytes",
  },
  {
    name: "33 B key",
    encryption: { keys: [K1, Uint8Array.from([...K2, 1])] },
    kind: RangeError,
    message: "journal key 1 must be 32 bytes",
  },
  {
    name: "repeated key",
    encryption: { keys: [K1, K2, Uint8Array.from(K1)] },
    kind: RangeError,
    message: "journal key 2 repeats journal key 0",
  },
  {
    name: "text flag",
    encryption: { keys: [K1], allowPlaintextRows: "yes" },
    kind: TypeError,
    message: "allowPlaintextRows must be a boolean",
  },
];

function holdsAnyOf(value: unknown, secrets: readonly Uint8Array[]): boolean {
  const shown = inspect(value, { showHidden: true, depth: Infinity }).replace(/\s+/g, "");
  return secrets.some((secret) =>
    [Buffer.from(secret).toString("hex"), Buffer.from(secret).toString("base64"), secret.join(",")].some((form) =>
      shown.includes(form),
    ),
  );
}

function journalOf(entries: readonly string[]): Journal {
  return { entries, epoch: 1, journalVersion: JOURNAL_VERSION, closed: false, parent: undefined };
}

function sealRun(key: Uint8Array, entries: readonly string[]): readonly string[] {
  return entryCodec({ encryption: { keys: [key] } }).sealNewRun(
    TENANT,
    RUN_ID,
    entries,
    JOURNAL_VERSION,
    undefined,
    false,
  );
}

function sealAppended(key: Uint8Array, seq: number, entry: string): string {
  return entryCodec({ encryption: { keys: [key] } }).sealAppend(TENANT, RUN_ID, seq, [entry], false)[0];
}

describe("journal cipher", () => {
  test("sealed entry decrypts with the spec AAD", () => {
    const seq = 7;
    const kid = specKeyId(K1);

    const sealed = sealAppended(K1, seq, ENTRY);

    assert.ok(sealed.startsWith(`${SEALED_PREFIX}${kid}:`));
    const payload = payloadOf(sealed);
    const decipher = createDecipheriv("aes-256-gcm", specRunKey(K1, TENANT, RUN_ID), payload.subarray(0, NONCE_BYTES), {
      authTagLength: TAG_BYTES,
    });
    decipher.setAAD(specAadV2(kid, seq, false, Buffer.alloc(0)));
    decipher.setAuthTag(payload.subarray(payload.length - TAG_BYTES));
    const opened = Buffer.concat([
      decipher.update(payload.subarray(NONCE_BYTES, payload.length - TAG_BYTES)),
      decipher.final(),
    ]);
    assert.equal(opened.toString("utf8"), ENTRY);
  });

  test("seal draws a fresh nonce per row", () => {
    const sealed = sealRun(K1, [ENTRY, ENTRY, ENTRY]);

    assert.equal(sealed.length, 3);
    for (const row of sealed) {
      assert.ok(row.startsWith(`${SEALED_PREFIX}${specKeyId(K1)}:`));
    }
    assert.equal(new Set(sealed.map(nonceOf)).size, 3);
  });

  test("opened journal holds the sealed entries byte for byte", () => {
    const entries = [ENTRY, "\uFEFF{}"];
    const codec = entryCodec({ encryption: { keys: [K1] } });
    const stored: Journal = {
      entries: codec.sealNewRun(TENANT, RUN_ID, entries, JOURNAL_VERSION, PARENT, true),
      epoch: 3,
      journalVersion: JOURNAL_VERSION,
      closed: true,
      parent: PARENT,
    };

    assert.deepEqual(codec.open(TENANT, RUN_ID, stored), { ...stored, entries });
  });

  test("new run round-trips final and binding", () => {
    const entries = [ENTRY, PADDED_ENTRY];
    const codec = entryCodec({ encryption: { keys: [K1] } });

    for (const closes of [true, false]) {
      for (const parent of [undefined, PARENT]) {
        const stored: Journal = {
          entries: codec.sealNewRun(TENANT, RUN_ID, entries, JOURNAL_VERSION, parent, closes),
          epoch: 1,
          journalVersion: JOURNAL_VERSION,
          closed: closes,
          parent,
        };

        assert.deepEqual(codec.open(TENANT, RUN_ID, stored).entries, entries);
        const refused = refusal(() => codec.open(TENANT, RUN_ID, { ...stored, closed: !closes }));
        assert.ok(refused instanceof JournalTampered, String(refused));
        assert.equal(refused.message, `run ${RUN_ID} entry 1 ${UNAUTHENTIC}`);
      }
    }
  });

  test("unsafe run row values are tampered at entry 0", () => {
    const codec = entryCodec({ encryption: { keys: [K1] } });
    const sealed = journalOf(codec.sealNewRun(TENANT, RUN_ID, [ENTRY], JOURNAL_VERSION, PARENT, false));
    const roundedEffect = 2 ** 53;
    const authenticForRoundedEffect = specSealed(
      K1,
      "hae2",
      specAadV2(specKeyId(K1), 0, false, specChildBinding(BigInt(JOURNAL_VERSION), PARENT.runId, BigInt(roundedEffect))),
      Buffer.from(ENTRY, "utf8"),
      TAG_BYTES,
    );
    const unsafeRunRows: readonly Journal[] = [
      { ...journalOf([authenticForRoundedEffect]), parent: { ...PARENT, effect: roundedEffect } },
      { ...sealed, parent: { ...PARENT, effect: -1 } },
      { ...sealed, parent: PARENT, journalVersion: -1 },
    ];

    for (const runRow of unsafeRunRows) {
      const refused = refusal(() => codec.open(TENANT, RUN_ID, runRow));

      assert.ok(refused instanceof JournalTampered, String(refused));
      assert.equal(refused.message, `run ${RUN_ID} entry 0 ${RUN_ROW_UNREADABLE}`);
    }
  });

  test("hae1 entry after an hae2 entry is tampered", () => {
    const codec = entryCodec({ encryption: { keys: [K1] } });
    const [first] = sealRun(K1, [ENTRY]);
    const authenticOlderEntry = specSeal(K1, 1, Buffer.from(ENTRY, "utf8"), TAG_BYTES);

    const refused = refusal(() => codec.open(TENANT, RUN_ID, journalOf([first, authenticOlderEntry])));

    assert.ok(refused instanceof JournalTampered, String(refused));
    assert.equal(refused.message, `run ${RUN_ID} entry 1 is sealed in format hae1 after an entry in format hae2`);
  });

  test("seal cap equals the vectors value", () => {
    assert.equal(SEAL_CAP_ENTRIES, 2 ** 30);
    assert.equal(VECTORS.seal_cap_entries, SEAL_CAP_ENTRIES);
  });

  test("seal below cap and at cap", (t) => {
    const codec = entryCodec({ encryption: { keys: [K1] } });
    const pastCap: ReadonlyArray<readonly [firstSeq: number, entries: readonly string[]]> = [
      [SEAL_CAP_ENTRIES, [ENTRY]],
      [SEAL_CAP_ENTRIES - 1, [ENTRY, ENTRY]],
    ];

    const nonces = t.mock.method(nodeCrypto, "randomBytes").mock;
    syncBuiltinESMExports();
    t.after(() => {
      t.mock.restoreAll();
      syncBuiltinESMExports();
    });

    const lastSealable = codec.sealAppend(TENANT, RUN_ID, SEAL_CAP_ENTRIES - 1, [ENTRY], false);

    assert.equal(lastSealable.length, 1);
    assert.ok(lastSealable[0].startsWith(SEALED_PREFIX));
    assert.equal(nonces.callCount(), 1);
    nonces.resetCalls();
    for (const [firstSeq, entries] of pastCap) {
      const refused = refusal(() => codec.sealAppend(TENANT, RUN_ID, firstSeq, entries, false));

      assert.ok(refused instanceof JournalSealCap, String(refused));
      assert.equal(refused.message, `run ${RUN_ID} ${PAST_SEAL_CAP}`);
    }
    assert.equal(nonces.callCount(), 0);
  });

  test("append at seq 0 is a defect", () => {
    const codecs = [entryCodec({}), entryCodec({ encryption: { keys: [K1] } })];

    for (const codec of codecs) {
      const refused = refusal(() => codec.sealAppend(TENANT, RUN_ID, 0, [ENTRY], false));

      assert.equal(refused.constructor, RangeError);
      assert.equal(refused.message, `an append to run ${RUN_ID} starts at entry 1 or later, got entry 0`);
    }
  });

  test("associated data refuses inconsistent aad", () => {
    const entry = { kid: specKeyId(K1), tenant: TENANT, runId: RUN_ID };
    const binding = { journalVersion: JOURNAL_VERSION, parent: undefined };
    const inconsistent: ReadonlyArray<readonly [aad: EntryAad, problem: string]> = [
      [{ ...entry, envelope: "hae1", seq: 0, final: true, binding: undefined }, HAE1_BINDS_NOTHING],
      [{ ...entry, envelope: "hae1", seq: 0, final: false, binding }, HAE1_BINDS_NOTHING],
      [{ ...entry, envelope: "hae2", seq: 0, final: false, binding: undefined }, HAE2_BINDS_AT_ENTRY_0],
      [{ ...entry, envelope: "hae2", seq: 3, final: false, binding }, HAE2_BINDS_AT_ENTRY_0],
      [
        { ...entry, envelope: "hae3", seq: 3, final: false, binding: undefined },
        "journal encryption format hae3 is not sealed or read",
      ],
    ];

    for (const [aad, problem] of inconsistent) {
      assert.equal(refusal(() => associatedData(aad)).message, problem);
    }
  });

  test("one run key derivation per call", (t) => {
    const fiveEntries = [ENTRY, ENTRY, ENTRY, ENTRY, ENTRY];
    const earlier = entryCodec({ encryption: { keys: [K1] } });
    const rotated = entryCodec({ encryption: { keys: [K2, K1] } });
    const derivations = t.mock.method(nodeCrypto, "hkdfSync").mock;
    syncBuiltinESMExports();
    t.after(() => {
      t.mock.restoreAll();
      syncBuiltinESMExports();
    });

    const oneKid = earlier.sealNewRun(TENANT, RUN_ID, fiveEntries, JOURNAL_VERSION, undefined, false);
    assert.equal(derivations.callCount(), 1);

    derivations.resetCalls();
    earlier.open(TENANT, RUN_ID, journalOf(oneKid));
    assert.equal(derivations.callCount(), 1);

    const twoKids = [...oneKid.slice(0, 2), ...rotated.sealAppend(TENANT, RUN_ID, 2, fiveEntries.slice(2), false)];
    derivations.resetCalls();
    assert.deepEqual(rotated.open(TENANT, RUN_ID, journalOf(twoKids)).entries, fiveEntries);
    assert.equal(derivations.callCount(), 2);
  });

  test("rotation ring opens rows of earlier keys", () => {
    const sealedWithK1 = sealRun(K1, [ENTRY]);
    const rotated = entryCodec({ encryption: { keys: [K2, K1] } });

    assert.deepEqual(rotated.open(TENANT, RUN_ID, journalOf(sealedWithK1)).entries, [ENTRY]);
    assert.ok(
      rotated.sealAppend(TENANT, RUN_ID, 1, [ENTRY], false)[0].startsWith(`${SEALED_PREFIX}${specKeyId(K2)}:`),
    );
  });

  test("caller mutation cannot change the ring", () => {
    const keys = [Uint8Array.from(K1)];
    const codec = entryCodec({ encryption: { keys } });
    const sealedBefore = codec.sealNewRun(TENANT, RUN_ID, [ENTRY], JOURNAL_VERSION, undefined, false);

    keys[0].fill(0);

    assert.deepEqual(codec.open(TENANT, RUN_ID, journalOf(sealedBefore)).entries, [ENTRY]);
    const sealedAfter = codec.sealNewRun(TENANT, RUN_ID, [ENTRY], JOURNAL_VERSION, undefined, false);
    assert.deepEqual(
      entryCodec({ encryption: { keys: [K1] } }).open(TENANT, RUN_ID, journalOf(sealedAfter)).entries,
      [ENTRY],
    );
  });

  describe("open rejects every moved, edited or foreign row", () => {
    for (const forgery of FORGERIES) {
      test(forgery.name, () => {
        const codec = entryCodec({ encryption: { keys: [K1, K2] } });
        const sealed = sealRun(K1, [ENTRY, PADDED_ENTRY]);
        const opening = { tenant: TENANT, runId: RUN_ID, ...forgery.forge(sealed[0], sealed[1]) };

        const refused = refusal(() => codec.open(opening.tenant, opening.runId, journalOf(opening.rows)));

        assert.ok(refused instanceof JournalTampered, String(refused));
        assert.equal(refused.message, `run ${opening.runId} entry ${forgery.seq} ${forgery.problem}`);
      });
    }
  });

  test("short auth tag is rejected", () => {
    const shortTagBytes = 12;
    const row = specSeal(K1, 0, Buffer.from(ENTRY, "utf8"), shortTagBytes);

    const refused = refusal(() => entryCodec({ encryption: { keys: [K1] } }).open(TENANT, RUN_ID, journalOf([row])));

    assert.ok(refused instanceof JournalTampered, String(refused));
    assert.equal(refused.message, `run ${RUN_ID} entry 0 ${UNAUTHENTIC}`);
  });

  test("authentic bytes that are not UTF-8 are rejected", () => {
    const row = specSeal(K1, 0, Buffer.from([0x7b, 0xff, 0x7d]), TAG_BYTES);

    const refused = refusal(() => entryCodec({ encryption: { keys: [K1] } }).open(TENANT, RUN_ID, journalOf([row])));

    assert.ok(refused instanceof JournalTampered, String(refused));
    assert.equal(refused.message, `run ${RUN_ID} entry 0 ${MALFORMED}`);
  });

  test("unknown or missing key raises JournalKeyMissing", () => {
    const sealed = sealAppended(K1, 1, ENTRY);

    const otherRing = entryCodec({ encryption: { keys: [K2], allowPlaintextRows: true } });

    const unknownKey = refusal(() => otherRing.open(TENANT, RUN_ID, journalOf([PLAINTEXT_ROW, sealed])));
    const noKey = refusal(() => entryCodec({}).open(TENANT, RUN_ID, journalOf([PLAINTEXT_ROW, sealed])));

    assert.ok(unknownKey instanceof JournalKeyMissing, String(unknownKey));
    assert.equal(
      unknownKey.message,
      `run ${RUN_ID} entry 1 is sealed with journal key ${specKeyId(K1)}, which is not configured`,
    );
    assert.ok(noKey instanceof JournalKeyMissing, String(noKey));
    assert.equal(noKey.message, `run ${RUN_ID} entry 1 is encrypted and the store has no journal key`);
  });

  test("newer format raises JournalIncompatible", () => {
    const newer = sealRun(K1, [ENTRY])[0].replace(SEALED_PREFIX, "hae3:");

    const refused = refusal(() => entryCodec({ encryption: { keys: [K1] } }).open(TENANT, RUN_ID, journalOf([newer])));

    assert.ok(refused instanceof JournalIncompatible, String(refused));
    assert.equal(
      refused.message,
      `run ${RUN_ID} entry 0 uses journal encryption format hae3, newer than this release reads`,
    );
  });

  test("plaintext rows follow the window rule", () => {
    const strict = entryCodec({ encryption: { keys: [K1] } });
    const window = entryCodec({ encryption: { keys: [K1], allowPlaintextRows: true } });
    const unkeyed = journalOf([PLAINTEXT_ROW]);

    const strictRefusal = refusal(() => strict.open(TENANT, RUN_ID, journalOf([PLAINTEXT_ROW])));
    const afterSealed = refusal(() =>
      window.open(TENANT, RUN_ID, journalOf([...sealRun(K1, [ENTRY]), PLAINTEXT_ROW])),
    );

    assert.ok(strictRefusal instanceof JournalTampered, String(strictRefusal));
    assert.equal(
      strictRefusal.message,
      `run ${RUN_ID} entry 0 is plaintext and the store requires encrypted entries (allowPlaintextRows)`,
    );
    assert.deepEqual(window.open(TENANT, RUN_ID, journalOf([PLAINTEXT_ROW, sealAppended(K1, 1, ENTRY)])).entries, [
      PLAINTEXT_ROW,
      ENTRY,
    ]);
    assert.ok(afterSealed instanceof JournalTampered, String(afterSealed));
    assert.equal(afterSealed.message, `run ${RUN_ID} entry 1 is plaintext after an encrypted entry`);
    assert.equal(entryCodec({}).open(TENANT, RUN_ID, unkeyed), unkeyed);
  });

  describe("key options are checked without echoing keys", () => {
    for (const rejected of REJECTED_ENCRYPTIONS) {
      test(rejected.name, () => {
        const refused = refusal(() => entryCodec({ encryption: rejected.encryption } as StoreOptions));

        assert.equal(refused.constructor, rejected.kind);
        assert.equal(refused.message, rejected.message);
      });
    }

    test("two keys with one key id", (t) => {
      t.mock.method(nodeCrypto, "hkdfSync", () => new ArrayBuffer(8));
      syncBuiltinESMExports();
      t.after(() => {
        t.mock.restoreAll();
        syncBuiltinESMExports();
      });

      const refused = refusal(() => entryCodec({ encryption: { keys: [K1, K2] } }));

      assert.equal(refused.constructor, RangeError);
      assert.equal(refused.message, "journal key 1 has the key id of journal key 0");
    });
  });

  test("no key material in errors or inspected codec", () => {
    const codec = entryCodec({ encryption: { keys: [K1, K2] } });
    const sealed = codec.sealNewRun(TENANT, RUN_ID, [ENTRY], JOURNAL_VERSION, undefined, false);
    const flipped = sealed.map((row) => withPayload(row, withFlippedCiphertextBit));
    const secrets = [K1, K2, specRunKey(K1, TENANT, RUN_ID), specRunKey(K2, TENANT, RUN_ID)];

    const exposed = [
      codec,
      refusal(() => codec.open(TENANT, RUN_ID, journalOf(flipped))),
      refusal(() => entryCodec({ encryption: { keys: [K2] } }).open(TENANT, RUN_ID, journalOf(sealed))),
      refusal(() => entryCodec({}).open(TENANT, RUN_ID, journalOf(sealed))),
    ];

    assert.deepEqual(exposed.map((value) => holdsAnyOf(value, secrets)), [false, false, false, false]);
    assert.ok(holdsAnyOf({ ring: [K1] }, secrets));
    assert.ok(holdsAnyOf({ runKey: specRunKey(K1, TENANT, RUN_ID) }, secrets));
  });

  test("lone surrogate tenant or run id is refused", () => {
    const loneSurrogate = "\uD800";
    const codec = entryCodec({ encryption: { keys: [K1] } });
    const stored = journalOf(sealRun(K1, [ENTRY]));

    const refusals = [
      refusal(() => codec.sealNewRun(loneSurrogate, RUN_ID, [ENTRY], JOURNAL_VERSION, undefined, false)),
      refusal(() => codec.sealAppend(TENANT, loneSurrogate, 1, [ENTRY], false)),
      refusal(() => codec.open(loneSurrogate, RUN_ID, stored)),
      refusal(() => codec.open(TENANT, loneSurrogate, stored)),
    ];

    for (const refused of refusals) {
      assert.equal(refused.constructor, TypeError);
      assert.equal(refused.message, "journal encryption needs well-formed Unicode in tenant and run id");
    }
  });

  test("sealed size stays within budget", () => {
    for (const entryBytes of [1, 4096]) {
      const [sealed] = sealRun(K1, ["x".repeat(entryBytes)]);

      assert.match(sealed, /^hae2:/);
      assert.ok(sealed.length <= (entryBytes * 4) / 3 + 80, `${entryBytes} B entry sealed to ${sealed.length} chars`);
    }
  });
});
