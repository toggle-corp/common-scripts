# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "httpx",
#   "rich",
# ]
# ///
"""Cronjob CPU/mem stats over a window. Self-managed kubie port-forward."""
from __future__ import annotations

import argparse
import os
import socket
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import contextmanager

import httpx
from rich.console import Console
from rich.table import Table


def wait_port(host: str, port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.25)
    raise RuntimeError(f"port {port} never opened")


@contextmanager
def port_forward(svc: str, svc_ns: str, local: int, remote: int):
    cmd = ["kubectl", "-n", svc_ns, "port-forward", f"svc/{svc}", f"{local}:{remote}"]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        try:
            wait_port("127.0.0.1", local)
        except RuntimeError:
            err = proc.stderr.read().decode(errors="replace") if proc.stderr else ""
            raise RuntimeError(f"port-forward failed: {err.strip() or 'no stderr'}")
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(5)
        except subprocess.TimeoutExpired:
            proc.kill()


def q(client: httpx.Client, expr: str) -> list[dict]:
    r = client.get("/api/v1/query", params={"query": expr})
    r.raise_for_status()
    j = r.json()
    if j["status"] != "success":
        raise RuntimeError(f"prom error: {j}")
    return j["data"]["result"]


def fmt_bytes(n: float) -> str:
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    i = 0
    while n >= 1024 and i < len(units) - 1:
        n /= 1024
        i += 1
    return f"{n:.1f} {units[i]}"


def fmt_cores(c: float) -> str:
    return f"{c*1000:.0f}m" if c < 1 else f"{c:.2f}"


def current_kube_ns() -> str | None:
    try:
        r = subprocess.run(
            ["kubectl", "config", "view", "--minify", "--output", "jsonpath={..namespace}"],
            capture_output=True, text=True, timeout=5,
        )
        ns = r.stdout.strip()
        return ns or None
    except (subprocess.SubprocessError, FileNotFoundError):
        return None


def main() -> int:
    p = argparse.ArgumentParser()
    default_ns = os.environ.get("KUBE_NAMESPACE") or current_kube_ns() or "default"
    p.add_argument("--namespace", default=default_ns,
                   help=f"target ns (default: {default_ns})")
    p.add_argument("--window", default="30d")
    p.add_argument("--rate-window", default="2m")
    p.add_argument("--cpu-step", default="2m")
    p.add_argument("--mem-step", default="2m")
    p.add_argument("--prom-svc", default="monitoring-kube-prometheus-prometheus")
    p.add_argument("--prom-ns", default="monitoring", help="namespace where Prom svc lives")
    p.add_argument("--local-port", type=int, default=9090)
    p.add_argument("--remote-port", type=int, default=9090)
    args = p.parse_args()

    ns, w, rw = args.namespace, args.window, args.rate_window
    cs, ms = args.cpu_step, args.mem_step
    cf = 'container!="",container!="POD"'

    queries = {
        "peak_cpu": (
            f'max_over_time('
            f'(sum by (pod) (rate(container_cpu_usage_seconds_total{{namespace="{ns}",{cf}}}[{rw}])))'
            f'[{w}:{cs}])'
        ),
        "avg_cpu": (
            f'avg_over_time('
            f'(sum by (pod) (rate(container_cpu_usage_seconds_total{{namespace="{ns}",{cf}}}[{rw}])) > 0)'
            f'[{w}:{cs}])'
        ),
        "peak_mem": (
            f'max_over_time('
            f'(sum by (pod) (container_memory_working_set_bytes{{namespace="{ns}",{cf}}}))'
            f'[{w}:{ms}])'
        ),
        "avg_mem": (
            f'avg_over_time('
            f'(sum by (pod) (container_memory_working_set_bytes{{namespace="{ns}",{cf}}}) > 0)'
            f'[{w}:{ms}])'
        ),
        "total_cpu_sec": (
            f'sum by (pod) (increase(container_cpu_usage_seconds_total{{namespace="{ns}",{cf}}}[{w}]))'
        ),
        "req_cpu": (
            f'sum by (pod) (last_over_time('
            f'kube_pod_container_resource_requests{{namespace="{ns}",resource="cpu"}}[{w}]))'
        ),
        "lim_cpu": (
            f'sum by (pod) (last_over_time('
            f'kube_pod_container_resource_limits{{namespace="{ns}",resource="cpu"}}[{w}]))'
        ),
        "req_mem": (
            f'sum by (pod) (last_over_time('
            f'kube_pod_container_resource_requests{{namespace="{ns}",resource="memory"}}[{w}]))'
        ),
        "lim_mem": (
            f'sum by (pod) (last_over_time('
            f'kube_pod_container_resource_limits{{namespace="{ns}",resource="memory"}}[{w}]))'
        ),
        "pod_to_job": (
            f'last_over_time(kube_pod_owner{{namespace="{ns}",owner_kind="Job"}}[{w}])'
        ),
        "job_to_cronjob": (
            f'last_over_time(kube_job_owner{{namespace="{ns}",owner_kind="CronJob"}}[{w}])'
        ),
    }

    console = Console()
    with console.status(f"[cyan]port-forward svc/{args.prom_svc} -n {args.prom_ns}[/cyan]") as status:
        with port_forward(args.prom_svc, args.prom_ns, args.local_port, args.remote_port):
            with httpx.Client(base_url=f"http://127.0.0.1:{args.local_port}", timeout=300) as c:
                results = {}
                for name, expr in queries.items():
                    status.update(f"[cyan]query[/cyan] {name}")
                    results[name] = q(c, expr)
            status.update("[cyan]aggregating[/cyan]")

    pod_to_job: dict[str, str] = {}
    for r in results["pod_to_job"]:
        m = r["metric"]
        pod_to_job[m["pod"]] = m["owner_name"]
    job_to_cj: dict[str, str] = {}
    for r in results["job_to_cronjob"]:
        m = r["metric"]
        job_to_cj[m["job_name"]] = m["owner_name"]
    pod_to_cj = {p: job_to_cj[j] for p, j in pod_to_job.items() if j in job_to_cj}

    METRIC_KEYS = (
        "peak_cpu", "avg_cpu", "peak_mem", "avg_mem", "total_cpu_sec",
        "req_cpu", "lim_cpu", "req_mem", "lim_mem",
    )
    agg: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for key in METRIC_KEYS:
        for r in results[key]:
            pod = r["metric"].get("pod")
            cj = pod_to_cj.get(pod)
            if not cj:
                continue
            agg[cj][key].append(float(r["value"][1]))

    def mean(xs: list[float]) -> float:
        return sum(xs) / len(xs) if xs else 0.0

    rows = []
    for cj, st in agg.items():
        peak_cpu = max(st["peak_cpu"], default=0.0)
        avg_cpu = mean(st["avg_cpu"])
        peak_mem = max(st["peak_mem"], default=0.0)
        avg_mem = mean(st["avg_mem"])
        # req/lim: take max across pods (in case of drift); 0 if unset
        req_cpu = max(st["req_cpu"], default=0.0)
        lim_cpu = max(st["lim_cpu"], default=0.0)
        req_mem = max(st["req_mem"], default=0.0)
        lim_mem = max(st["lim_mem"], default=0.0)
        # Suggested values
        # CPU: req = max(avg*1.25, peak*0.5), lim = peak*1.5
        # Mem: req = peak*1.15, lim = peak*1.30
        new_req_cpu = max(avg_cpu * 1.25, peak_cpu * 0.5) if peak_cpu > 0 else 0.0
        new_lim_cpu = peak_cpu * 1.5
        new_req_mem = peak_mem * 1.15
        new_lim_mem = peak_mem * 1.30
        rows.append({
            "cronjob": cj,
            "pods": sum(1 for _, c in pod_to_cj.items() if c == cj),
            "peak_cpu": peak_cpu, "avg_cpu": avg_cpu,
            "peak_mem": peak_mem, "avg_mem": avg_mem,
            "total_cpu_sec": sum(st["total_cpu_sec"]),
            "req_cpu": req_cpu, "lim_cpu": lim_cpu,
            "req_mem": req_mem, "lim_mem": lim_mem,
            "new_req_cpu": new_req_cpu, "new_lim_cpu": new_lim_cpu,
            "new_req_mem": new_req_mem, "new_lim_mem": new_lim_mem,
        })
    rows.sort(key=lambda r: r["peak_mem"], reverse=True)

    def pct(used: float, cap: float) -> str:
        if cap <= 0:
            return "[dim]—[/dim]"
        p = used / cap * 100
        color = "red" if p > 90 else "yellow" if p > 70 else "green"
        return f"[{color}]{p:.0f}%[/{color}]"

    def cores_or_dash(c: float) -> str:
        return fmt_cores(c) if c > 0 else "[dim]—[/dim]"

    def bytes_or_dash(n: float) -> str:
        return fmt_bytes(n) if n > 0 else "[dim]—[/dim]"

    tc = Table(title=f"CPU  ns={ns}  window={w}")
    tc.add_column("CronJob", overflow="fold")
    tc.add_column("Pods", justify="right")
    tc.add_column("Peak", justify="right")
    tc.add_column("Avg*", justify="right")
    tc.add_column("Total·s", justify="right")
    tc.add_column("Req", justify="right")
    tc.add_column("Lim", justify="right")
    tc.add_column("%Req", justify="right")
    tc.add_column("%Lim", justify="right")
    tc.add_column("→Req", justify="right", style="cyan")
    tc.add_column("→Lim", justify="right", style="cyan")
    for r in rows:
        tc.add_row(
            r["cronjob"], str(r["pods"]),
            cores_or_dash(r["peak_cpu"]), cores_or_dash(r["avg_cpu"]),
            f"{r['total_cpu_sec']:.0f}" if r["total_cpu_sec"] > 0 else "[dim]—[/dim]",
            cores_or_dash(r["req_cpu"]), cores_or_dash(r["lim_cpu"]),
            pct(r["peak_cpu"], r["req_cpu"]), pct(r["peak_cpu"], r["lim_cpu"]),
            cores_or_dash(r["new_req_cpu"]), cores_or_dash(r["new_lim_cpu"]),
        )
    console.print(tc)

    tm = Table(title=f"Memory  ns={ns}  window={w}")
    tm.add_column("CronJob", overflow="fold")
    tm.add_column("Pods", justify="right")
    tm.add_column("Peak", justify="right")
    tm.add_column("Avg*", justify="right")
    tm.add_column("Req", justify="right")
    tm.add_column("Lim", justify="right")
    tm.add_column("%Req", justify="right")
    tm.add_column("%Lim", justify="right")
    tm.add_column("→Req", justify="right", style="cyan")
    tm.add_column("→Lim", justify="right", style="cyan")
    for r in rows:
        tm.add_row(
            r["cronjob"], str(r["pods"]),
            bytes_or_dash(r["peak_mem"]), bytes_or_dash(r["avg_mem"]),
            bytes_or_dash(r["req_mem"]), bytes_or_dash(r["lim_mem"]),
            pct(r["peak_mem"], r["req_mem"]), pct(r["peak_mem"], r["lim_mem"]),
            bytes_or_dash(r["new_req_mem"]), bytes_or_dash(r["new_lim_mem"]),
        )
    console.print(tm)

    console.print(
        "[dim]* avg = mean while running (idle gaps filtered, mean across pods).  "
        "%Req/%Lim = peak ÷ configured.  "
        "→Req/→Lim = suggested new values.  "
        "CPU: →Req=max(avg×1.25, peak×0.5)  →Lim=peak×1.5.  "
        "Mem: →Req=peak×1.15  →Lim=peak×1.30.[/dim]"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
