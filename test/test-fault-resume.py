#!/usr/bin/env python3
"""Intercept live mongo-stream migration midstream using fault-harness TcpProxy."""

import argparse
import os
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlparse


def send_proxy(proxy, command: str) -> None:
    proxy.stdin.write(command + "\n")
    proxy.stdin.flush()
    if not select.select([proxy.stdout], [], [], 10)[0]:
        raise AssertionError(f"timed out waiting for proxy ack on '{command}'")
    ack = proxy.stdout.readline().strip()
    assert ack == "applied", f"unexpected proxy response '{ack}' for '{command}'"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", default="./target/debug/mongo-stream")
    parser.add_argument("--proxy", default="./target/debug/examples/mongo_fault_proxy")
    parser.add_argument(
        "--source",
        default=os.environ.get(
            "MONGO_SOURCE", "mongodb://127.0.0.1:27017/?replicaSet=rs0&directConnection=true"
        ),
    )
    parser.add_argument(
        "--target",
        default=os.environ.get("MONGO_TARGET", "mongodb://127.0.0.1:27018/?directConnection=true"),
    )
    parser.add_argument("--db", default="test")
    parser.add_argument("--collection", default="resplix_orders")
    parser.add_argument("--size", default="16MB")
    args = parser.parse_args()

    parsed = urlparse(args.source)
    upstream_host = parsed.hostname or "127.0.0.1"
    if upstream_host == "localhost":
        upstream_host = "127.0.0.1"
    upstream = f"{upstream_host}:{parsed.port or 27017}"

    workdir = tempfile.mkdtemp(prefix="mongo-fault-")
    proxy = None
    try:
        subprocess.run(
            [
                args.bin,
                "seed",
                "--target",
                args.source,
                "--db",
                args.db,
                "--collection",
                args.collection,
                "--size",
                args.size,
                "--profile",
                "wide",
                "--workers",
                "4",
                "--reset",
            ],
            check=True,
        )

        proxy = subprocess.Popen(
            [args.proxy, upstream],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        if not select.select([proxy.stdout], [], [], 10)[0]:
            raise AssertionError("timed out waiting for mongo_fault_proxy listener address")
        proxy_addr = proxy.stdout.readline().strip()
        proxied_source = f"mongodb://{proxy_addr}/?directConnection=true"
        ckpt_dir = os.path.join(workdir, "checkpoints")

        migrate = subprocess.Popen(
            [
                args.bin,
                "migrate",
                "--source",
                proxied_source,
                "--target",
                args.target,
                "--db",
                args.db,
                "--collection",
                args.collection,
                "--chunk-size-mb",
                "1",
                "--batch-size",
                "100",
                "--checkpoint-dir",
                ckpt_dir,
            ]
        )
        time.sleep(0.6)
        send_proxy(proxy, "delay 100")
        time.sleep(0.4)
        send_proxy(proxy, "down")
        migrate.send_signal(signal.SIGKILL)
        migrate.wait(timeout=10)

        send_proxy(proxy, "delay 0")
        send_proxy(proxy, "up")
        subprocess.run(
            [
                args.bin,
                "migrate",
                "--source",
                proxied_source,
                "--target",
                args.target,
                "--db",
                args.db,
                "--collection",
                args.collection,
                "--chunk-size-mb",
                "1",
                "--batch-size",
                "100",
                "--checkpoint-dir",
                ckpt_dir,
            ],
            check=True,
        )
        subprocess.run(
            [
                args.bin,
                "verify",
                "--source",
                args.source,
                "--target",
                args.target,
                "--db",
                args.db,
                "--collection",
                args.collection,
                "--checkpoint-file",
                ckpt_dir,
            ],
            check=True,
        )
        send_proxy(proxy, "quit")
        print("Verified MongoDB midstream fault-harness interception, SIGKILL resumption, and Merkle parity.")
        return 0
    finally:
        if proxy is not None and proxy.poll() is None:
            proxy.kill()
            proxy.wait(timeout=5)
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
