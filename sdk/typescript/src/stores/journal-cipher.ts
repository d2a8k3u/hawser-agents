import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createSecretKey,
  hkdfSync,
  randomBytes,
  type KeyObject,
} from "node:crypto";
import { types } from "node:util";

import { JournalIncompatible, JournalKeyMissing, JournalSealCap, JournalTampered } from "../errors.ts";
import { requireAppendedSeq, type Journal, type Parent, type StoreOptions } from "./store.ts";

export type RunBinding = {
  readonly journalVersion: number;
  readonly parent: Parent | undefined;
};

export type EntryAad = {
  readonly envelope: string;
  readonly kid: string;
  readonly tenant: string;
  readonly runId: string;
  readonly seq: number;
  readonly final: boolean;
  readonly binding: RunBinding | undefined;
};

export type EntryCodec = {
  sealNewRun(
    tenant: string,
    runId: string,
    entries: readonly string[],
    journalVersion: number,
    parent: Parent | undefined,
    closes: boolean,
  ): readonly string[];
  sealAppend(
    tenant: string,
    runId: string,
    firstSeq: number,
    entries: readonly string[],
    closes: boolean,
  ): readonly string[];
  open(tenant: string, runId: string, journal: Journal): Journal;
};

type UncheckedEncryption = { readonly keys?: unknown; readonly allowPlaintextRows?: unknown };

type RingKey = { readonly kid: string; readonly key: KeyObject };

type SealedRow = { readonly kind: "sealed"; readonly envelope: string; readonly kid: string };

type StoredRow =
  | { readonly kind: "plaintext" }
  | SealedRow
  | { readonly kind: "newer"; readonly tag: string }
  | { readonly kind: "malformed" };

export const ENVELOPE_V2 = "hae2";
export const SEAL_CAP_ENTRIES = 2 ** 30;

const ENVELOPE_V1 = "hae1";
const READ_ENVELOPES: readonly string[] = [ENVELOPE_V1, ENVELOPE_V2];
const ENVELOPE_TAG = /^hae[0-9]{1,9}:/;
const KEY_ID = /^[0-9a-f]{16}$/;
const PLAINTEXT_START = "{";
const FIELD_END = ":";
const CIPHER = "aes-256-gcm";
const DIGEST = "sha256";
const KEY_ID_INFO = "hawser-agents journal key id v1";
const RUN_KEY_INFO = "hawser-agents journal run key v1";
const NO_SALT = new Uint8Array(0);
const KEY_ID_BYTES = 8;
const KEY_BYTES = 32;
const NONCE_BYTES = 12;
const TAG_BYTES = 16;
const SMALLEST_PAYLOAD_BYTES = NONCE_BYTES + TAG_BYTES;
const LENGTH_PREFIX_BYTES = 4;
const U64_BYTES = 8;
const NOT_FINAL = Buffer.from([0]);
const FINAL = Buffer.from([1]);
const ROOT_RUN = Buffer.from([0]);
const CHILD_RUN = Buffer.from([1]);
const KID_START = ENVELOPE_V2.length + FIELD_END.length;
const KID_END = KID_START + KEY_ID_BYTES * 2;
const PAYLOAD_START = KID_END + FIELD_END.length;
const STRICT_UTF8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

const PLAINTEXT_ENTRIES: EntryCodec = {
  sealNewRun: (_tenant, _runId, entries) => entries,
  sealAppend(_tenant, runId, firstSeq, entries) {
    requireAppendedSeq(runId, firstSeq);
    return entries;
  },
  open(_tenant, runId, journal) {
    const seq = journal.entries.findIndex((text) => ENVELOPE_TAG.test(text));
    if (seq >= 0) {
      throw new JournalKeyMissing(`${entryLabel(runId, seq)} is encrypted and the store has no journal key`);
    }
    return journal;
  },
};

export function entryCodec(options: StoreOptions): EntryCodec {
  const encryption: unknown = options.encryption;
  if (encryption === undefined) {
    return PLAINTEXT_ENTRIES;
  }
  if (typeof encryption !== "object" || encryption === null || Array.isArray(encryption)) {
    throw new TypeError("encryption must be an object with a keys array");
  }
  const { keys, allowPlaintextRows }: UncheckedEncryption = encryption;
  const secretKeys = checkedSecretKeys(keys);
  if (allowPlaintextRows !== undefined && typeof allowPlaintextRows !== "boolean") {
    throw new TypeError("allowPlaintextRows must be a boolean");
  }
  const kids = secretKeys.map(keyId);
  requireNoRepeat(kids, (kid, earlier) => kid === earlier, "has the key id of");
  return sealedEntries(
    secretKeys.map((key, position) => ({ kid: kids[position], key })),
    allowPlaintextRows === true,
  );
}

export function keyId(key: KeyObject): string {
  return Buffer.from(hkdfSync(DIGEST, key, NO_SALT, KEY_ID_INFO, KEY_ID_BYTES)).toString("hex");
}

export function runKey(key: KeyObject, tenant: string, runId: string): KeyObject {
  const run = createHash(DIGEST).update(lengthPrefixed(tenant)).update(lengthPrefixed(runId)).digest();
  const info = Buffer.concat([Buffer.from(RUN_KEY_INFO), run]);
  return createSecretKey(new Uint8Array(hkdfSync(DIGEST, key, NO_SALT, info, KEY_BYTES)));
}

export function associatedData(aad: EntryAad): Buffer {
  const entry = Buffer.concat([
    Buffer.from(aad.envelope, "ascii"),
    Buffer.from(aad.kid, "hex"),
    lengthPrefixed(aad.tenant),
    lengthPrefixed(aad.runId),
    u64(aad.seq),
  ]);
  if (aad.envelope === ENVELOPE_V1) {
    if (aad.final || aad.binding !== undefined) {
      throw new Error("an hae1 entry binds neither a final flag nor a run row");
    }
    return entry;
  }
  if (aad.envelope !== ENVELOPE_V2) {
    throw new Error(`journal encryption format ${aad.envelope} is not sealed or read`);
  }
  if ((aad.binding !== undefined) !== (aad.seq === 0)) {
    throw new Error("an hae2 entry binds the run row at entry 0 only");
  }
  const final = aad.final ? FINAL : NOT_FINAL;
  return aad.binding === undefined
    ? Buffer.concat([entry, final])
    : Buffer.concat([entry, final, runBindingBytes(aad.binding)]);
}

export function sealEntry(runKey: KeyObject, aad: EntryAad, nonce: Uint8Array, entry: string): string {
  const cipher = createCipheriv(CIPHER, runKey, nonce, { authTagLength: TAG_BYTES });
  cipher.setAAD(associatedData(aad));
  const payload = Buffer.concat([nonce, cipher.update(entry, "utf8"), cipher.final(), cipher.getAuthTag()]);
  return `${aad.envelope}${FIELD_END}${aad.kid}${FIELD_END}${payload.toString("base64")}`;
}

export function openEntry(runKey: KeyObject, aad: EntryAad, text: string): string {
  const { runId, seq } = aad;
  const encoded = text.slice(PAYLOAD_START);
  const payload = Buffer.from(encoded, "base64");
  if (payload.toString("base64") !== encoded || payload.length < SMALLEST_PAYLOAD_BYTES) {
    throw malformedEntry(runId, seq);
  }
  const decipher = createDecipheriv(CIPHER, runKey, payload.subarray(0, NONCE_BYTES), { authTagLength: TAG_BYTES });
  decipher.setAAD(associatedData(aad));
  decipher.setAuthTag(payload.subarray(payload.length - TAG_BYTES));
  const unverified = decipher.update(payload.subarray(NONCE_BYTES, payload.length - TAG_BYTES));
  let verifiedTail: Buffer;
  try {
    verifiedTail = decipher.final();
  } catch {
    throw new JournalTampered(`${entryLabel(runId, seq)} failed authentication`);
  }
  try {
    return STRICT_UTF8.decode(Buffer.concat([unverified, verifiedTail]));
  } catch {
    throw malformedEntry(runId, seq);
  }
}

function checkedSecretKeys(keys: unknown): readonly KeyObject[] {
  if (!Array.isArray(keys)) {
    throw new TypeError("journal keys must be an array of Uint8Array");
  }
  const candidates: readonly unknown[] = keys;
  const keyBytes = candidates.map((key, position) => {
    if (!types.isUint8Array(key)) {
      throw new TypeError(`journal key ${position} must be a Uint8Array`);
    }
    return key;
  });
  if (keyBytes.length === 0) {
    throw new RangeError("journal keys must hold at least one key");
  }
  const secretKeys = keyBytes.map((key, position) => {
    if (key.length !== KEY_BYTES) {
      throw new RangeError(`journal key ${position} must be ${KEY_BYTES} bytes`);
    }
    return createSecretKey(key);
  });
  requireNoRepeat(secretKeys, (key, earlier) => key.equals(earlier), "repeats");
  return secretKeys;
}

function requireNoRepeat<Item>(
  items: readonly Item[],
  same: (item: Item, earlier: Item) => boolean,
  relation: string,
): void {
  items.forEach((item, position) => {
    const earlier = items.findIndex((candidate) => same(item, candidate));
    if (earlier < position) {
      throw new RangeError(`journal key ${position} ${relation} journal key ${earlier}`);
    }
  });
}

function requireWellFormed(tenant: string, runId: string): void {
  if (!tenant.isWellFormed() || !runId.isWellFormed()) {
    throw new TypeError("journal encryption needs well-formed Unicode in tenant and run id");
  }
}

function sealedEntries(ringKeys: readonly RingKey[], allowPlaintextRows: boolean): EntryCodec {
  const [current] = ringKeys;
  const ring = new Map(ringKeys.map(({ kid, key }) => [kid, key]));

  function sealed(
    tenant: string,
    runId: string,
    firstSeq: number,
    entries: readonly string[],
    closes: boolean,
    binding: RunBinding | undefined,
  ): readonly string[] {
    requireWellFormed(tenant, runId);
    const lastSeq = firstSeq + entries.length - 1;
    if (lastSeq >= SEAL_CAP_ENTRIES) {
      throw sealCapReached(runId, Math.max(firstSeq, SEAL_CAP_ENTRIES));
    }
    const key = runKey(current.key, tenant, runId);
    return entries.map((entry, position) => {
      const seq = firstSeq + position;
      const aad: EntryAad = {
        envelope: ENVELOPE_V2,
        kid: current.kid,
        tenant,
        runId,
        seq,
        final: closes && seq === lastSeq,
        binding: seq === 0 ? binding : undefined,
      };
      return sealEntry(key, aad, randomBytes(NONCE_BYTES), entry);
    });
  }

  return {
    sealNewRun: (tenant, runId, entries, journalVersion, parent, closes) =>
      sealed(tenant, runId, 0, entries, closes, { journalVersion, parent }),
    sealAppend(tenant, runId, firstSeq, entries, closes) {
      requireAppendedSeq(runId, firstSeq);
      return sealed(tenant, runId, firstSeq, entries, closes, undefined);
    },
    open(tenant, runId, journal) {
      requireWellFormed(tenant, runId);
      const runKeys = new Map<string, KeyObject>();
      let sealedRowSeen = false;
      let hae2RowSeen = false;
      const entries = journal.entries.map((text, seq) => {
        const row = storedRow(text);
        if (row.kind === "plaintext") {
          requirePlaintextAllowed(runId, seq, allowPlaintextRows, sealedRowSeen);
          return text;
        }
        if (row.kind === "newer") {
          throw new JournalIncompatible(
            `${entryLabel(runId, seq)} uses journal encryption format ${row.tag}, newer than this release reads`,
          );
        }
        if (row.kind === "malformed") {
          throw malformedEntry(runId, seq);
        }
        if (row.envelope === ENVELOPE_V1 && hae2RowSeen) {
          throw olderEnvelopeAfterNewer(runId, seq);
        }
        hae2RowSeen = row.envelope === ENVELOPE_V2;
        const ringKey = ring.get(row.kid);
        if (ringKey === undefined) {
          throw new JournalKeyMissing(
            `${entryLabel(runId, seq)} is sealed with journal key ${row.kid}, which is not configured`,
          );
        }
        const key = runKeys.get(row.kid) ?? runKey(ringKey, tenant, runId);
        runKeys.set(row.kid, key);
        sealedRowSeen = true;
        return openEntry(key, storedEntryAad(row, tenant, runId, seq, journal), text);
      });
      return { ...journal, entries };
    },
  };
}

function storedEntryAad(row: SealedRow, tenant: string, runId: string, seq: number, journal: Journal): EntryAad {
  const entry = { envelope: row.envelope, kid: row.kid, tenant, runId, seq };
  if (row.envelope === ENVELOPE_V1) {
    return { ...entry, final: false, binding: undefined };
  }
  const final = journal.closed && seq === journal.entries.length - 1;
  if (seq !== 0) {
    return { ...entry, final, binding: undefined };
  }
  const binding: RunBinding = { journalVersion: journal.journalVersion, parent: journal.parent };
  if (!isEncodable(binding)) {
    throw runBindingUnreadable(runId);
  }
  return { ...entry, final, binding };
}

function storedRow(text: string): StoredRow {
  if (text.startsWith(PLAINTEXT_START)) {
    return { kind: "plaintext" };
  }
  const envelope = READ_ENVELOPES.find((known) => text.startsWith(`${known}${FIELD_END}`));
  if (envelope !== undefined) {
    const kid = text.slice(KID_START, KID_END);
    return KEY_ID.test(kid) && text.startsWith(FIELD_END, KID_END)
      ? { kind: "sealed", envelope, kid }
      : { kind: "malformed" };
  }
  if (ENVELOPE_TAG.test(text)) {
    return { kind: "newer", tag: text.slice(0, text.indexOf(FIELD_END)) };
  }
  return { kind: "malformed" };
}

function requirePlaintextAllowed(
  runId: string,
  seq: number,
  allowPlaintextRows: boolean,
  sealedRowSeen: boolean,
): void {
  if (!allowPlaintextRows) {
    throw new JournalTampered(
      `${entryLabel(runId, seq)} is plaintext and the store requires encrypted entries (allowPlaintextRows)`,
    );
  }
  if (sealedRowSeen) {
    throw new JournalTampered(`${entryLabel(runId, seq)} is plaintext after an encrypted entry`);
  }
}

function malformedEntry(runId: string, seq: number): JournalTampered {
  return new JournalTampered(`${entryLabel(runId, seq)} is not a valid encrypted entry`);
}

function entryLabel(runId: string, seq: number): string {
  return `run ${runId} entry ${seq}`;
}

function sealCapReached(runId: string, seq: number): JournalSealCap {
  return new JournalSealCap(
    `${entryLabel(runId, seq)} is past the seal cap of ${SEAL_CAP_ENTRIES} entries per run key; start a new run`,
  );
}

function runBindingUnreadable(runId: string): JournalTampered {
  return new JournalTampered(
    `${entryLabel(runId, 0)} has a run row parent or journal version that cannot be authenticated`,
  );
}

function olderEnvelopeAfterNewer(runId: string, seq: number): JournalTampered {
  return new JournalTampered(
    `${entryLabel(runId, seq)} is sealed in format ${ENVELOPE_V1} after an entry in format ${ENVELOPE_V2}`,
  );
}

function isU64Encodable(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

function isEncodable(binding: RunBinding): boolean {
  return (
    isU64Encodable(binding.journalVersion) &&
    (binding.parent === undefined || isU64Encodable(binding.parent.effect))
  );
}

function runBindingBytes(binding: RunBinding): Buffer {
  if (!isEncodable(binding)) {
    throw new RangeError("a bound journal version or parent effect is not a non-negative safe integer");
  }
  const journalVersion = u64(binding.journalVersion);
  const parent = binding.parent;
  return parent === undefined
    ? Buffer.concat([journalVersion, ROOT_RUN])
    : Buffer.concat([journalVersion, CHILD_RUN, lengthPrefixed(parent.runId), u64(parent.effect)]);
}

function u64(value: number): Buffer {
  const bytes = Buffer.alloc(U64_BYTES);
  bytes.writeBigUInt64BE(BigInt(value));
  return bytes;
}

function lengthPrefixed(text: string): Buffer {
  const utf8 = Buffer.from(text, "utf8");
  const length = Buffer.alloc(LENGTH_PREFIX_BYTES);
  length.writeUInt32BE(utf8.length);
  return Buffer.concat([length, utf8]);
}
