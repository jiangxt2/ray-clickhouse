"""Check ClickHouse HTTP readiness from the Ray cluster network."""

from __future__ import annotations

import argparse
import http.client
import sys
import time
from collections.abc import Sequence


def _query_succeeds(host: str, timeout: float) -> bool:
    connection = http.client.HTTPConnection(host, port=8123, timeout=timeout)
    try:
        connection.request("GET", "/?query=SELECT%201")
        response = connection.getresponse()
        return response.status == 200 and response.read(16).strip() == b"1"
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def wait_for_clickhouse(hosts: Sequence[str], timeout: float = 90.0) -> None:
    """Wait for SQL to succeed on each named endpoint within one deadline."""
    targets = list(dict.fromkeys(hosts))
    if not targets:
        raise ValueError("at least one ClickHouse host is required")
    deadline = time.monotonic() + timeout
    print(f"Checking ClickHouse HTTP readiness: {', '.join(targets)}", flush=True)
    pending = targets[:]
    while time.monotonic() < deadline:
        pending = []
        for index, host in enumerate(targets):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                pending.extend(targets[index:])
                break
            if not _query_succeeds(host, min(2.0, remaining)):
                pending.append(host)
        if not pending:
            print(f"ClickHouse HTTP ready: {', '.join(targets)}", flush=True)
            return
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(1.0, remaining))
    raise TimeoutError(f"ClickHouse HTTP not ready: {', '.join(pending)}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("hosts", nargs="+")
    args = parser.parse_args()
    try:
        wait_for_clickhouse(args.hosts)
    except TimeoutError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
