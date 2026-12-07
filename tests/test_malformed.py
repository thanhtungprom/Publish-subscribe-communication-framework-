#!/usr/bin/env python3
"""
Abnormal Input & Resilience Test (BTL IT4062 - De tai 16)
Tests:
  1. Invalid magic number (0xDEAD) -> rejected/closed cleanly.
  2. Oversized payload header (50 MB) -> rejected/closed cleanly.
  3. Abrupt disconnect / TCP RST mid-stream.
  4. Server survives all edge cases and continues serving legitimate clients.
"""

import socket
import struct
import sys
import time

MAGIC = 0x5053
VERSION = 0x01
MSG_CONNECT = 0x01
MSG_CONNACK = 0x02
MSG_PUBLISH = 0x07
MSG_ERROR = 0x0E
STATUS_OK = 200


def test_malformed(host="127.0.0.1", port=9000):
    print("=" * 70)
    print("  TEST: MALFORMED INPUT & RESILIENCE")
    print(f"  Target: {host}:{port}")
    print("=" * 70)

    # 1. Invalid Magic
    print("[TEST 1] Sending invalid magic bytes (0xDEAD)...")
    s1 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s1.settimeout(3.0)
    s1.connect((host, port))
    bad_header = struct.pack("!HBBHHI", 0xDEAD, VERSION, MSG_CONNECT, 0, STATUS_OK, 4) + b"test"
    s1.sendall(bad_header)
    try:
        resp = s1.recv(1024)
        if len(resp) >= 12:
            _, _, mtype, _, status, _ = struct.unpack("!HBBHHI", resp[:12])
            assert mtype == MSG_ERROR and status >= 400, f"Unexpected response: type={mtype}, status={status}"
            print(f"  -> Server returned ERROR ({status}) and rejected invalid magic.")
        else:
            print("  -> Server closed connection immediately as expected.")
    except (ConnectionResetError, BrokenPipeError):
        print("  -> Server reset/closed connection as expected.")
    finally:
        s1.close()

    # 2. Oversized Payload
    print("[TEST 2] Sending header with excessive payload length (50 MB)...")
    s2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s2.settimeout(3.0)
    s2.connect((host, port))
    giant_header = struct.pack("!HBBHHI", MAGIC, VERSION, MSG_PUBLISH, 4, STATUS_OK, 50 * 1024 * 1024) + b"test"
    s2.sendall(giant_header)
    try:
        resp2 = s2.recv(1024)
        if len(resp2) >= 12:
            _, _, mtype, _, status, _ = struct.unpack("!HBBHHI", resp2[:12])
            assert mtype == MSG_ERROR and status >= 400, f"Unexpected response: type={mtype}, status={status}"
            print(f"  -> Server returned ERROR ({status}) for oversized payload.")
        else:
            print("  -> Server closed connection gracefully as expected.")
    except (ConnectionResetError, BrokenPipeError):
        print("  -> Server reset/closed connection as expected.")
    finally:
        s2.close()

    # 3. Abrupt RST disconnect
    print("[TEST 3] Abrupt RST disconnect during mid-stream...")
    s3 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s3.settimeout(3.0)
    s3.connect((host, port))
    s3.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))  # send RST on close
    s3.sendall(b"partial-garba")
    s3.close()
    print("  -> Client connection reset via TCP RST.")

    # 4. Verify Server is still running and healthy
    time.sleep(0.3)
    print("[TEST 4] Verifying broker server is still healthy and responsive...")
    s4 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s4.settimeout(3.0)
    s4.connect((host, port))
    valid_hdr = struct.pack("!HBBHHI", MAGIC, VERSION, MSG_CONNECT, 0, STATUS_OK, 8) + b"verifier"
    s4.sendall(valid_hdr)
    resp4 = s4.recv(1024)
    s4.close()
    assert len(resp4) >= 12, "Server failed to respond to legitimate client after attacks!"
    magic, _, mtype, _, status, _ = struct.unpack("!HBBHHI", resp4[:12])
    assert magic == MAGIC and mtype == MSG_CONNACK and status == STATUS_OK, (
        f"Unexpected CONNACK: magic={hex(magic)}, type={mtype}, status={status}"
    )

    print("\n[VERDICT: PASSED]")
    print("  ✓ Server did not crash under malformed input or abrupt disconnection.")
    print("  ✓ Legitimate traffic continues to be served flawlessly.")
    print("=" * 70)


if __name__ == "__main__":
    h = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    p = int(sys.argv[2]) if len(sys.argv) > 2 else 9000
    test_malformed(h, p)
