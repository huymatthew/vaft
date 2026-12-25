#!/usr/bin/env python3
"""
Benchmark cho cụm VAFT (3 node, HTTP admin port 8001/8002/8003).
Chạy:  python3 bench.py latency      # độ trễ ghi/đọc
       python3 bench.py failover 5   # kill (cô lập) leader 5 lần, đo downtime + mất dữ liệu
Cần cụm đang chạy (docker compose up). Chỉ dùng thư viện chuẩn.
"""
import json, statistics, sys, threading, time, urllib.request, urllib.error

PORTS = [8001, 8002, 8003]
TIMEOUT = 2.0


def http(method, port, path, body=None):
    req = urllib.request.Request(
        f"http://localhost:{port}{path}",
        data=body.encode() if body is not None else None,
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:  # timeout, connection refused...
        return 0, str(e)


def command(port, cmd):
    code, text = http("POST", port, "/api/command", cmd)
    try:
        return code, json.loads(text)
    except Exception:
        return code, {"raw": text}


def find_leader():
    for p in PORTS:
        code, text = http("GET", p, "/api/status")
        if code == 200:
            try:
                data = json.loads(text)
                if data.get("role") == "LEADER" and not data.get("networkIsolated"):
                    return p
            except Exception:
                pass
    return None


def wait_leader(max_wait=10):
    end = time.time() + max_wait
    while time.time() < end:
        p = find_leader()
        if p:
            return p
        time.sleep(0.05)
    raise RuntimeError("Không tìm thấy leader")


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * q))]


def summarize(name, lat_ms, wall_s):
    print(f"{name:<28} n={len(lat_ms):<6} "
          f"p50={pct(lat_ms, .5):7.2f}ms  p95={pct(lat_ms, .95):7.2f}ms  "
          f"p99={pct(lat_ms, .99):7.2f}ms  throughput={len(lat_ms) / wall_s:8.1f} req/s")


def run_load(label, fn, total, concurrency):
    lat, lock = [], threading.Lock()
    counter = iter(range(total))
    errors = [0]

    def worker():
        while True:
            with lock:
                i = next(counter, None)
            if i is None:
                return
            t = time.perf_counter()
            ok = fn(i)
            dt = (time.perf_counter() - t) * 1000
            with lock:
                if ok:
                    lat.append(dt)
                else:
                    errors[0] += 1

    t0 = time.perf_counter()
    ths = [threading.Thread(target=worker) for _ in range(concurrency)]
    [t.start() for t in ths]
    [t.join() for t in ths]
    wall = time.perf_counter() - t0
    if lat:
        summarize(label, lat, wall)
    print(f"   lỗi: {errors[0]}")


def latency():
    leader = wait_leader()
    print(f"Leader: node trên cổng {leader}\n")
    for c in (1, 8, 32):
        run_load(f"WRITE (SET) c={c}",
                 lambda i: command(leader, f"SET bench:{c}:{i} v{i}")[1].get("status") == "COMMITTED",
                 total=500, concurrency=c)
    http("POST", leader, "/api/command", "SET bench:read x")
    for c in (1, 8, 32):
        run_load(f"READ  (GET) c={c}",
                 lambda i: http("GET", leader, "/api/command?key=bench:read")[0] == 200,
                 total=2000, concurrency=c)


def failover(rounds):
    for r in range(1, rounds + 1):
        leader = wait_leader()
        acked, stamps = [], []  # key đã COMMITTED, và thời điểm mỗi lần commit
        stop = threading.Event()

        def writer():
            i, port = 0, leader
            while not stop.is_set():
                key = f"fo:{r}:{i}"
                code, res = command(port, f"SET {key} {i}")
                if res.get("status") == "COMMITTED":
                    acked.append(key)
                    stamps.append(time.perf_counter())
                    i += 1
                else:
                    time.sleep(0.02)
                    port = find_leader() or port

        th = threading.Thread(target=writer)
        th.start()
        time.sleep(1.0)  # cho ghi ổn định trước khi gây lỗi

        t_fail = time.perf_counter()
        http("POST", leader, "/api/chaos/isolate")
        time.sleep(4.0)  # đủ để bầu leader mới và ghi tiếp
        stop.set()
        th.join()
        http("POST", leader, "/api/chaos/heal")
        time.sleep(2.0)  # cho node cũ đồng bộ lại

        # downtime = khoảng trống lớn nhất giữa hai lần commit liên tiếp
        after = [s for s in stamps if s >= t_fail - 0.5]
        gaps = [b - a for a, b in zip(after, after[1:])]
        downtime = max(gaps) * 1000 if gaps else float("nan")

        # kiểm tra mất dữ liệu: mọi key đã COMMITTED phải còn trên leader hiện tại
        new_leader = wait_leader()
        lost = sum(1 for k in acked
                   if http("GET", new_leader, f"/api/command?key={k}")[0] != 200
                   or "null" in http("GET", new_leader, f"/api/command?key={k}")[1].lower())
        print(f"Vòng {r}: leader cũ={leader} -> mới={new_leader} | "
              f"downtime ≈ {downtime:.0f} ms | đã commit={len(acked)} | mất={lost}")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "latency"
    if mode == "latency":
        latency()
    elif mode == "failover":
        failover(int(sys.argv[2]) if len(sys.argv) > 2 else 3)
    else:
        print(__doc__)