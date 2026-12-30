"""Run a command through a local TCP relay for serial ClickHouse HTTP queries.

    CH_HOST=127.0.0.1 python3 link.py 100 20 env MIX_ENV=prod mix run bench.exs

The child connects to 127.0.0.1:$CH_PROXY_PORT. Pace uploads per connection
and delay the first response bytes once per exchange. Assumes no pipelining
or interim responses. Downloads are unthrottled. This approximates a link
without simulating TCP congestion, packet loss or a changing RTT.
"""

import argparse
from contextlib import suppress
import os
import select
import signal
import socket
import socketserver
import subprocess
import sys
import threading
import time


def run(destination, bytes_per_second, delay, command):
    def relay(client, _address, _server):
        with socket.create_connection(destination) as upstream, suppress(BrokenPipeError, ConnectionResetError):
            inputs = [client, upstream]
            for sock in inputs:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            waiting = False
            while True:
                poll_start = time.monotonic()
                ready, _, _ = select.select(inputs, [], [])
                for source in ready:
                    data = source.recv(256 * 1024)
                    if source is client:
                        if not data:
                            upstream.shutdown(socket.SHUT_WR)
                            inputs.remove(client)
                            continue
                        now = time.monotonic()
                        # Keep a cumulative clock to absorb sleep jitter. Reset on
                        # each new request or a pause waiting for input (>1 ms).
                        if not waiting or now - poll_start > 0.001:
                            deadline = now
                            waiting = True
                        deadline += len(data) / bytes_per_second
                        if deadline > now:
                            time.sleep(deadline - now)
                        upstream.sendall(data)
                    else:
                        if not data:
                            return
                        if waiting:
                            time.sleep(delay)
                            waiting = False
                        client.sendall(data)

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), relay) as listener:
        listener.daemon_threads = True
        threading.Thread(target=listener.serve_forever, args=(0.05,), daemon=True).start()
        env = dict(os.environ, CH_PROXY_PORT=str(listener.server_address[1]))
        try:
            return subprocess.run(command, env=env).returncode
        finally:
            listener.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mbps", type=float)
    parser.add_argument("delay_ms", type=float)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command or args.mbps <= 0 or args.delay_ms < 0:
        parser.error("expected positive Mbit/s, nonnegative delay in ms and a command")
    # Let subprocess.run clean up the child if this wrapper is terminated.
    signal.signal(signal.SIGTERM, lambda sig, frame: sys.exit(128 + sig))
    target = (os.environ["CH_HOST"], 8123)
    status = run(target, args.mbps * 125_000, args.delay_ms / 1000, args.command)
    sys.exit(status if status >= 0 else 128 - status)
