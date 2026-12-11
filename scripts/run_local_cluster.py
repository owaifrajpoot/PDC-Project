#!/usr/bin/env python3
"""
MarketScale — run the distributed system on ONE machine (coordinator + N worker
processes on localhost). Used by the automated tests and by the container
benchmarks. This is a functional/single-host simulation: it exercises the real
TCP protocol, leases and recovery, but it is NOT a multi-node measurement.
Real 3-node runs use cluster/ scripts on the lab PCs.

Fault injection (--fault):
  kill:W:P:F    SIGKILL worker W when pass P reaches fraction F of its chunks (crash-stop)
  stop:W:P:F    SIGSTOP worker W at that point (frozen machine: only heartbeat timeout detects it)
  coord:P:F     SIGKILL the coordinator at that point, then restart it with --resume
  cmd:P:F       run --fault-cmd at that point (cluster mode, e.g. "ssh pc2 pkill -9 marketscale_worker")

Example:
  python3 scripts/run_local_cluster.py --bin bin --input data/s1m.csv --support 0.001 --conf 0.2 \
      --workers 3 --threads 1 --fault kill:2:1:0.5
"""
import argparse
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for blk in iter(lambda: f.read(1 << 20), b""):
            h.update(blk)
    return h.hexdigest()


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def exe(bin_dir, name):
    p = os.path.join(bin_dir, name)
    return p + ".exe" if os.name == "nt" and not p.endswith(".exe") else p


def run_cluster(bin_dir, input_path, support, conf, workers=3, threads=1, chunks=32, fault=None,
                workdir=None, hb_timeout=3.0, timeout_s=900, quiet=True, external=False, port=None,
                fault_cmd=None):
    """external=True: do not spawn workers; persistent workers on other machines
    (cluster/run_worker.sh --persistent) connect to `port`. A fault "cmd:P:F" then
    runs the shell command `fault_cmd` (e.g. ssh node2 pkill -9 marketscale_worker)."""
    workdir = workdir or tempfile.mkdtemp(prefix="ms_cluster_")
    os.makedirs(workdir, exist_ok=True)
    ckpt = os.path.join(workdir, "ckpt")
    os.makedirs(ckpt, exist_ok=True)
    port = port or free_port()
    out_prefix = os.path.join(workdir, "dist")
    stats_path = os.path.join(workdir, "stats.json")
    coord_cmd = [exe(bin_dir, "marketscale_coord"), "--input", input_path, "--support", str(support),
                 "--conf", str(conf), "--port", str(port), "--chunks", str(chunks),
                 "--min-workers", str(workers), "--max-workers", str(workers),
                 "--hb-timeout", str(hb_timeout), "--out", out_prefix, "--stats", stats_path,
                 "--events", os.path.join(workdir, "events.csv"), "--checkpoint", ckpt]

    fk = None
    if fault:
        parts = fault.split(":")
        if parts[0] in ("kill", "stop"):
            fk = {"kind": parts[0], "worker": int(parts[1]), "pass": int(parts[2]), "frac": float(parts[3])}
        elif parts[0] == "coord":
            fk = {"kind": "coord", "pass": int(parts[1]), "frac": float(parts[2])}
        elif parts[0] == "cmd":
            if not fault_cmd:
                raise ValueError("fault cmd:P:F needs fault_cmd")
            fk = {"kind": "cmd", "pass": int(parts[1]), "frac": float(parts[2])}
        else:
            raise ValueError("bad --fault " + fault)

    info = {"workdir": workdir, "fault": fault, "events": []}
    t0 = time.perf_counter()
    coord_log = open(os.path.join(workdir, "coord.log"), "w")

    def start_coord(resume=False):
        return subprocess.Popen(coord_cmd + (["--resume"] if resume else []), stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, bufsize=1)

    coord = start_coord()
    time.sleep(0.2)
    wprocs = []
    for i in range(0 if external else workers):
        wl = open(os.path.join(workdir, f"worker{i + 1}.log"), "w")
        wprocs.append(subprocess.Popen([exe(bin_dir, "marketscale_worker"), "--coord", f"127.0.0.1:{port}",
                                        "--input", input_path, "--threads", str(threads), "--name", f"w{i + 1}",
                                        "--persistent"], stdout=wl, stderr=subprocess.STDOUT))
        time.sleep(0.05)  # join order = worker id order (w1 -> id 1, ...)

    fired = False
    stopped_pid = None
    restarts = 0
    try:
        while True:
            line = coord.stdout.readline()
            if line == "":
                rc = coord.wait()
                if fk and fk["kind"] == "coord" and fired and restarts == 0:
                    restarts += 1
                    info["events"].append(("coord_restart", time.perf_counter() - t0))
                    coord = start_coord(resume=True)
                    continue
                if rc != 0:
                    raise RuntimeError(f"coordinator exited with {rc}; see {workdir}/coord.log")
                break
            coord_log.write(line)
            now = time.perf_counter() - t0
            if "WORKER_DEAD" in line:
                info["events"].append(("detected", now, line.strip()))
            m = re.match(r"PROGRESS pass=(\d) done=(\d+)/(\d+)", line)
            if fk and not fired and m:
                p, d, k = int(m.group(1)), int(m.group(2)), int(m.group(3))
                if p == fk["pass"] and d >= fk["frac"] * k:
                    fired = True
                    if fk["kind"] == "coord":
                        coord.kill()
                        info["events"].append(("coord_killed", now))
                    elif fk["kind"] == "cmd":
                        subprocess.Popen(fault_cmd, shell=True)
                        info["events"].append(("worker_cmd_kill", now))
                    else:
                        wp = wprocs[fk["worker"] - 1]
                        sig = signal.SIGKILL if fk["kind"] == "kill" else signal.SIGSTOP
                        os.kill(wp.pid, sig)
                        if fk["kind"] == "stop":
                            stopped_pid = wp.pid
                        info["events"].append((f"worker{fk['worker']}_{fk['kind']}", now))
            if time.perf_counter() - t0 > timeout_s:
                raise RuntimeError("cluster run timed out")
    finally:
        for wp in wprocs:
            try:
                if stopped_pid == wp.pid:
                    os.kill(wp.pid, signal.SIGCONT)
                wp.kill()
            except Exception:
                pass
        for wp in wprocs:
            try:
                wp.wait(timeout=5)
            except Exception:
                pass
        coord_log.close()

    wall = time.perf_counter() - t0
    with open(stats_path) as f:
        stats = json.load(f)
    info.update({
        "stats": stats,
        "driver_wall_s": wall,
        "itemsets_sha256": sha256(out_prefix + "_itemsets.csv"),
        "rules_sha256": sha256(out_prefix + "_rules.csv"),
        "out_prefix": out_prefix,
    })
    # detection latency measured on the driver's clock (fault time -> WORKER_DEAD line)
    kill_t = next((e[1] for e in info["events"] if e[0].startswith("worker")), None)
    det_t = next((e[1] for e in info["events"] if e[0] == "detected"), None)
    info["detection_latency_s"] = (det_t - kill_t) if (kill_t is not None and det_t is not None) else None
    return info


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bin", default="bin")
    ap.add_argument("--input", required=True)
    ap.add_argument("--support", type=float, default=0.001)
    ap.add_argument("--conf", type=float, default=0.2)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--threads", type=int, default=1)
    ap.add_argument("--chunks", type=int, default=32)
    ap.add_argument("--fault", default=None)
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--external", action="store_true", help="workers run on other machines (persistent mode)")
    ap.add_argument("--port", type=int, default=None)
    ap.add_argument("--fault-cmd", default=None, help="shell command run for --fault cmd:P:F")
    a = ap.parse_args()
    info = run_cluster(a.bin, a.input, a.support, a.conf, a.workers, a.threads, a.chunks, a.fault, a.workdir,
                       external=a.external, port=a.port, fault_cmd=a.fault_cmd)
    s = info["stats"]
    print(json.dumps({k: info[k] for k in ("workdir", "fault", "events", "driver_wall_s", "detection_latency_s",
                                           "itemsets_sha256", "rules_sha256")}, indent=2))
    print(json.dumps({"timings_ms": s["timings_ms"], "fault_tolerance": s["fault_tolerance"]}, indent=2))


if __name__ == "__main__":
    main()
