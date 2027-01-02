"""The native S3 client offers the hybrid post-quantum key exchange first.

Nothing in the SDK configures it: it is the default of ``rustls`` with
``aws-lc-rs``. This test fails if a dependency update changes that default.
"""

from __future__ import annotations

import socket
import struct
import threading

import pytest
from datalake_medallion_sdk import StorageError
from datalake_medallion_sdk._s3 import sweep_for

X25519MLKEM768 = 0x11EC
X25519 = 0x001D
SUPPORTED_GROUPS = 10
KEY_SHARE = 51


def _extensions(hello: bytes) -> dict[int, bytes]:
    """Extensions of a TLS ClientHello, from its first record."""
    at = 5 + 4 + 2 + 32  # record header, handshake header, version, random
    at += 1 + hello[at]  # session id
    at += 2 + struct.unpack_from(">H", hello, at)[0]  # cipher suites
    at += 1 + hello[at]  # compression methods
    end = at + 2 + struct.unpack_from(">H", hello, at)[0]
    at += 2
    found = {}
    while at < end:
        kind, length = struct.unpack_from(">HH", hello, at)
        found[kind] = hello[at + 4 : at + 4 + length]
        at += 4 + length
    return found


def _first_client_hello(listener: socket.socket, received: list[bytes]) -> None:
    """Keeps the first record of the first connection, and closes every one."""
    while True:
        try:
            connection, _ = listener.accept()
        except OSError:
            return
        with connection:
            data = b""
            while len(data) < 5 or len(data) < 5 + struct.unpack_from(">H", data, 3)[0]:
                chunk = connection.recv(16_384)
                if not chunk:
                    break
                data += chunk
            received.append(data)


def test_s3_requests_offer_the_hybrid_key_exchange_first() -> None:
    received: list[bytes] = []
    with socket.create_server(("127.0.0.1", 0)) as listener:
        threading.Thread(target=_first_client_hello, args=(listener, received), daemon=True).start()
        sweep = sweep_for(
            {
                "s3.endpoint": f"https://127.0.0.1:{listener.getsockname()[1]}",
                "s3.region": "us-east-1",
                "s3.access-key-id": "test",
                "s3.secret-access-key": "test",
            }
        )
        assert sweep is not None
        with pytest.raises(StorageError):  # the listener never answers the handshake
            sweep.delete("b", ["k"])
    extensions = _extensions(received[0])
    groups = struct.unpack(f">{len(extensions[SUPPORTED_GROUPS]) // 2}H", extensions[10])[1:]
    assert groups[0] == X25519MLKEM768
    assert X25519 in groups, "servers without it still connect"
    first_share = struct.unpack_from(">H", extensions[KEY_SHARE], 2)[0]
    assert first_share == X25519MLKEM768, "sent in the first flight: no extra round trip"
