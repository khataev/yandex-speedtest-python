import os
from collections.abc import Iterator
from typing import NamedTuple
from uuid import uuid4


class MultipartParams(NamedTuple):
    boundary: str
    payload: bytes
    prefix: bytes
    suffix: bytes

    def body(self) -> bytes:
        return self.prefix + self.payload + self.suffix

    def iter_chunks(self, chunk_size: int) -> Iterator[bytes | memoryview]:
        yield self.prefix
        data = memoryview(self.payload)
        for offset in range(0, len(data), chunk_size):
            yield data[offset : offset + chunk_size]
        yield self.suffix

    def size(self) -> int:
        # len(bytes) is O(1)
        return len(self.payload)


class MultipartFactory:
    def __init__(self) -> None:
        self._params: MultipartParams | None = None

    def __call__(self, size: int) -> MultipartParams:
        if self._params is not None and self._params.size() == size:
            return self._params
        else:
            payload = os.urandom(size)
            boundary = uuid4().hex
            prefix = (
                f"--{boundary}\r\n"
                'Content-Disposition: form-data; name="data"; filename="blob"\r\n'
                "Content-Type: application/octet-stream\r\n"
                "\r\n"
            ).encode("ascii")
            suffix = f"\r\n--{boundary}--\r\n".encode("ascii")
            params = MultipartParams(
                boundary=boundary, payload=payload, prefix=prefix, suffix=suffix
            )

            self._params = params

            return params
