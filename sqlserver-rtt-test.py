#!/usr/bin/env python3
"""
sql_rtt.py - measure round-trip time to a SQL Server (or any TCP port) using only
the Python 3 standard library. No driver, no credentials needed.

Per sample it measures:
  tcp     time for the TCP connect (SYN -> SYN/ACK), i.e. pure network RTT
  prelogin  time for a TDS pre-login request -> response, i.e. network RTT plus
            the SQL Server's own handling (proves a real SQL Server answers)

Usage:
  python sql_rtt.py HOST [-p 1433] [-n 100] [-i 0.2] [-t 3]
  python sql_rtt.py sqlnode2 -n 500 -i 0.05 --csv out.csv
  python sql_rtt.py 10.0.0.5 --tcp-only        # works against any TCP port
"""
import argparse
import socket
import statistics
import struct
import sys
import time


def build_prelogin():
    # Option table: VERSION(0x00), ENCRYPTION(0x01), TERMINATOR(0xFF)
    version = struct.pack(">IH", 0x0F000000, 0)       # 6 bytes
    encryption = b"\x00"                               # ENCRYPT_OFF (server decides)
    table_len = 5 + 5 + 1
    opts = (
        struct.pack(">BHH", 0x00, table_len, len(version))
        + struct.pack(">BHH", 0x01, table_len + len(version), len(encryption))
        + b"\xff"
    )
    payload = opts + version + encryption
    header = struct.pack(">BBHHBB", 0x12, 0x01, 8 + len(payload), 0, 1, 0)
    return header + payload


PRELOGIN = build_prelogin()


def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("connection closed by peer")
        buf += chunk
    return buf


def sample(host, port, timeout, tcp_only):
    t0 = time.perf_counter()
    s = socket.create_connection((host, port), timeout=timeout)
    t1 = time.perf_counter()
    try:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if tcp_only:
            return (t1 - t0) * 1000, None
        s.settimeout(timeout)
        t2 = time.perf_counter()
        s.sendall(PRELOGIN)
        hdr = recv_exact(s, 8)
        t3 = time.perf_counter()
        if hdr[0] != 0x04:
            raise ValueError("unexpected TDS packet type 0x%02x (not a SQL Server?)" % hdr[0])
        return (t1 - t0) * 1000, (t3 - t2) * 1000
    finally:
        s.close()


def pct(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    k = min(len(sorted_vals) - 1, max(0, int(round(p / 100.0 * (len(sorted_vals) - 1)))))
    return sorted_vals[k]


def summary(name, vals):
    if not vals:
        print("%-9s no data" % name)
        return
    v = sorted(vals)
    sd = statistics.pstdev(v) if len(v) > 1 else 0.0
    print("%-9s min %8.3f  avg %8.3f  med %8.3f  p95 %8.3f  p99 %8.3f  max %8.3f  sd %7.3f  (ms)"
          % (name, v[0], sum(v) / len(v), statistics.median(v), pct(v, 95), pct(v, 99), v[-1], sd))


def main():
    ap = argparse.ArgumentParser(description="Measure TCP / SQL Server round-trip time (stdlib only).")
    ap.add_argument("host")
    ap.add_argument("-p", "--port", type=int, default=1433)
    ap.add_argument("-n", "--count", type=int, default=100)
    ap.add_argument("-i", "--interval", type=float, default=0.2, help="seconds between samples")
    ap.add_argument("-t", "--timeout", type=float, default=3.0)
    ap.add_argument("--tcp-only", action="store_true", help="only measure TCP connect time")
    ap.add_argument("--csv", help="write raw samples to this CSV file")
    ap.add_argument("-q", "--quiet", action="store_true", help="don't print each sample")
    a = ap.parse_args()

    print("Target %s:%d  samples=%d  interval=%.3fs" % (a.host, a.port, a.count, a.interval))
    tcp, tds, errors, rows = [], [], 0, []
    try:
        for i in range(1, a.count + 1):
            try:
                c, p = sample(a.host, a.port, a.timeout, a.tcp_only)
                tcp.append(c)
                if p is not None:
                    tds.append(p)
                rows.append((i, c, p))
                if not a.quiet:
                    print("%4d  tcp %8.3f ms%s" % (i, c, "" if p is None else "   prelogin %8.3f ms" % p))
            except Exception as e:
                errors += 1
                rows.append((i, None, None))
                print("%4d  ERROR: %s" % (i, e))
            if i < a.count:
                time.sleep(a.interval)
    except KeyboardInterrupt:
        print("\ninterrupted")

    print("\n--- %s:%d  ok=%d  errors=%d ---" % (a.host, a.port, len(tcp), errors))
    summary("tcp", tcp)
    if not a.tcp_only:
        summary("prelogin", tds)
    if a.csv:
        with open(a.csv, "w") as f:
            f.write("sample,tcp_ms,prelogin_ms\n")
            for i, c, p in rows:
                f.write("%d,%s,%s\n" % (i, "" if c is None else "%.3f" % c, "" if p is None else "%.3f" % p))
        print("raw samples written to", a.csv)
    return 0 if tcp else 1


if __name__ == "__main__":
    sys.exit(main())