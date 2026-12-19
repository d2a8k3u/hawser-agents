from collections.abc import AsyncIterator

import httpx

IDENTITY_CODING = "identity"
UNENCODED_REPLY_HEADERS = {"accept-encoding": IDENTITY_CODING}


class ResponseTooLarge(Exception):
    pass


def is_content_encoded(response: httpx.Response) -> bool:
    content_coding: str = response.headers.get("content-encoding", IDENTITY_CODING)
    return content_coding.strip().lower() != IDENTITY_CODING


async def capped_chunks(
    response: httpx.Response, max_bytes: int
) -> AsyncIterator[bytes]:
    received = 0
    async for chunk in response.aiter_raw():
        received += len(chunk)
        if received > max_bytes:
            raise ResponseTooLarge
        yield chunk


async def read_capped(response: httpx.Response, max_bytes: int) -> bytes:
    body = bytearray()
    async for chunk in capped_chunks(response, max_bytes):
        body += chunk
    return bytes(body)
