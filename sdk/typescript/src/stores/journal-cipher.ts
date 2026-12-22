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

import { JournalIncompatible, JournalKeyMissing, JournalTampered } from "../errors.ts";
import type { Journal, StoreOptions } from "./store.ts";

export type EntryCodec = {
  seal(tenant: string, runId: string, firstSeq: number, entries: readonly string[]): readonly string[];
  open(tenant: string, runId: string, journal: Journal): Journal;
};

type UncheckedEncryption = { readonly keys?: unknown; readonly allowPlaintextRows?: unknown };

type RingKey = { readonly kid: string; readonly key: KeyObject };

type StoredRow =
  | { readonly kind: "plaintext" }
  | { readonly kind: "sealed"; readonly kid: string }
  | { readonly kind: "newer"; readonly tag: string }
  | { readonly kind: "malformed" };

const ENVELOPE_V1 = "hae1";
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
const SEQ_BYTES = 8;
const KID_START = ENVELOPE_V1.length + FIELD_END.length;
const KID_END = KID_START + KEY_ID_BYTES * 2;
const STRICT_UTF8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

const PLAINTEXT_ENTRIES: EntryCodec = {
  seal: (_tenant, _runId, _firstSeq, entries) => entries,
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

export function sealEntry(
  runKey: KeyObject,
  kid: string,
  tenant: string,
  runId: string,
  seq: number,
  nonce: Uint8Array,
  entry: string,
): string {
  const cipher = createCipheriv(CIPHER, runKey, nonce, { authTagLength: TAG_BYTES });
  cipher.setAAD(associatedData(kid, tenant, runId, seq));
  const payload = Buffer.concat([nonce, cipher.update(entry, "utf8"), cipher.final(), cipher.getAuthTag()]);
  return `${envelopePrefix(kid)}${payload.toString("base64")}`;
}

export function openEntry(
  runKey: KeyObject,
  kid: string,
  tenant: string,
  runId: string,
  seq: number,
  text: string,
): string {
  const encoded = text.slice(envelopePrefix(kid).length);
  const payload = Buffer.from(encoded, "base64");
  if (payload.toString("base64") !== encoded || payload.length < SMALLEST_PAYLOAD_BYTES) {
    throw malformedEntry(runId, seq);
  }
  const decipher = createDecipheriv(CIPHER, runKey, payload.subarray(0, NONCE_BYTES), { authTagLength: TAG_BYTES });
  decipher.setAAD(associatedData(kid, tenant, runId, seq));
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

  return {
    seal(tenant, runId, firstSeq, entries) {
      requireWellFormed(tenant, runId);
      const key = runKey(current.key, tenant, runId);
      return entries.map((entry, position) =>
        sealEntry(key, current.kid, tenant, runId, firstSeq + position, randomBytes(NONCE_BYTES), entry),
      );
    },
    open(tenant, runId, journal) {
      requireWellFormed(tenant, runId);
      const runKeys = new Map<string, KeyObject>();
      let sealedRowSeen = false;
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
        const ringKey = ring.get(row.kid);
        if (ringKey === undefined) {
          throw new JournalKeyMissing(
            `${entryLabel(runId, seq)} is sealed with journal key ${row.kid}, which is not configured`,
          );
        }
        const key = runKeys.get(row.kid) ?? runKey(ringKey, tenant, runId);
        runKeys.set(row.kid, key);
        sealedRowSeen = true;
        return openEntry(key, row.kid, tenant, runId, seq, text);
      });
      return { ...journal, entries };
    },
  };
}

function storedRow(text: string): StoredRow {
  if (text.startsWith(PLAINTEXT_START)) {
    return { kind: "plaintext" };
  }
  if (text.startsWith(`${ENVELOPE_V1}${FIELD_END}`)) {
    const kid = text.slice(KID_START, KID_END);
    return KEY_ID.test(kid) && text.startsWith(FIELD_END, KID_END) ? { kind: "sealed", kid } : { kind: "malformed" };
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

function envelopePrefix(kid: string): string {
  return `${ENVELOPE_V1}${FIELD_END}${kid}${FIELD_END}`;
}

function associatedData(kid: string, tenant: string, runId: string, seq: number): Buffer {
  const sequence = Buffer.alloc(SEQ_BYTES);
  sequence.writeBigUInt64BE(BigInt(seq));
  return Buffer.concat([
    Buffer.from(ENVELOPE_V1),
    Buffer.from(kid, "hex"),
    lengthPrefixed(tenant),
    lengthPrefixed(runId),
    sequence,
  ]);
}

function lengthPrefixed(text: string): Buffer {
  const utf8 = Buffer.from(text, "utf8");
  const length = Buffer.alloc(LENGTH_PREFIX_BYTES);
  length.writeUInt32BE(utf8.length);
  return Buffer.concat([length, utf8]);
}
