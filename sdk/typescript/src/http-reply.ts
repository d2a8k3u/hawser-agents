export const IDENTITY_CODING = "identity";
export const UNENCODED_REPLY_HEADERS: Readonly<Record<string, string>> = { "accept-encoding": IDENTITY_CODING };

export class BodyTooLarge extends Error {
  static {
    this.prototype.name = "BodyTooLarge";
  }

  constructor(maxBytes: number) {
    super(`reply body over ${maxBytes} bytes`);
  }
}

export function isContentEncoded(contentEncoding: string | null | undefined): boolean {
  return (
    contentEncoding !== null && contentEncoding !== undefined && contentEncoding.trim().toLowerCase() !== IDENTITY_CODING
  );
}

export async function* cappedChunks<Chunk extends Uint8Array>(
  chunks: AsyncIterable<Chunk>,
  maxBytes: number,
): AsyncGenerator<Chunk> {
  let received = 0;
  for await (const chunk of chunks) {
    received += chunk.byteLength;
    if (received > maxBytes) {
      throw new BodyTooLarge(maxBytes);
    }
    yield chunk;
  }
}
