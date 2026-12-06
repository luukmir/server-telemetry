import argparse
from collections import deque
import gzip
import hashlib
import heapq
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import shutil
import signal
import socket
import subprocess
import threading
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_HOST = os.environ.get("MONITOR_HOST", "0.0.0.0")
DEFAULT_PORT = int(os.environ.get("MONITOR_PORT", "8099"))
DEFAULT_INTERVAL = float(os.environ.get("MONITOR_INTERVAL", "2.0"))
DOCKER_INTERVAL = 10.0
HISTORY_MAXLEN = 30


class StaticAssetCache:
    """In-memory cache for static files with mtime invalidation, ETag, and gzip."""

    def __init__(self, routes):
        # routes: {url_path: (file_path, content_type, cache_control, compressible)}
        self._routes = routes
        self._cache = {}
        self._lock = threading.Lock()

    def get(self, url_path):
        route = self._routes.get(url_path)
        if route is None:
            return None
        file_path, content_type, cache_control, compressible = route
        try:
            st = os.stat(file_path)
        except OSError:
            return None

        mtime_ns = st.st_mtime_ns
        with self._lock:
            entry = self._cache.get(url_path)
            if entry is not None and entry["mtime_ns"] == mtime_ns:
                return entry

        try:
            with open(file_path, "rb") as f:
                raw = f.read()
        except OSError:
            return None

        etag = f'"{hashlib.sha256(raw).hexdigest()[:16]}"'
        gz = gzip.compress(raw, compresslevel=6) if compressible else None
        entry = {
            "mtime_ns": mtime_ns,
            "raw": raw,
            "gzip": gz,
            "etag": etag,
            "content_type": content_type,
            "cache_control": cache_control,
        }
        with self._lock:
            self._cache[url_path] = entry
        return entry


class DockerCollector:
    """Non-blocking background Docker stats collector so SSE ticks are never stalled."""

    def __init__(self, interval=DOCKER_INTERVAL):
        self._interval = interval
        self._docker_bin = shutil.which("docker")
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._active = False
        self._containers = []
        self._last_check = 0.0
        self._thread = None

    def set_active(self, active):
        with self._lock:
            changed = self._active != active
            self._active = active
            if active and self._docker_bin and (self._thread is None or not self._thread.is_alive()):
                self._thread = threading.Thread(
                    target=self._run, name="docker-collector", daemon=True
                )
                self._thread.start()
        if changed and active:
            self._wake.set()

    def stop(self):
        self._stop.set()
        self._wake.set()

    def snapshot(self):
        with self._lock:
            return self._containers

    def _run(self):
        backoff = self._interval
        while not self._stop.is_set():
            with self._lock:
                active = self._active
            if not active:
                self._wake.wait(timeout=1.0)
                self._wake.clear()
                continue

            now = time.monotonic()
            remaining = backoff - (now - self._last_check)
            if remaining > 0 and self._last_check > 0.0:
                self._wake.wait(timeout=remaining)
                self._wake.clear()
                continue

            ok, containers = self._poll_once()
            self._last_check = time.monotonic()
            with self._lock:
                if ok:
                    self._containers = containers
            # Back off slightly if docker daemon is unavailable or permission denied
            backoff = self._interval if ok else min(backoff * 2.0, 60.0)

    def _poll_once(self):
        try:
            ps_res = subprocess.run(
                [self._docker_bin, "ps", "--format", "{{.Names}}\t{{.Status}}\t{{.Image}}"],
                capture_output=True,
                text=True,
                timeout=3,
            )
            if ps_res.returncode != 0:
                return False, []

            status_map = {}
            for line in ps_res.stdout.splitlines():
                if not line:
                    continue
                parts = line.split("\t", 2)
                if len(parts) == 3:
                    name, status, image = parts
                    status_map[name] = {"status": status, "image": image}

            # Skip slow `docker stats` call completely when no containers are running
            if not status_map:
                return True, []

            stats_res = subprocess.run(
                [
                    self._docker_bin,
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}",
                ],
                capture_output=True,
                text=True,
                timeout=4,
            )
            stats_map = {}
            if stats_res.returncode == 0:
                for line in stats_res.stdout.splitlines():
                    if not line:
                        continue
                    parts = line.split("\t", 2)
                    if len(parts) == 3:
                        name, cpu, mem = parts
                        stats_map[name] = {
                            "cpu": cpu,
                            "mem": mem.split("/", 1)[0].strip(),
                        }

            containers = []
            for name, info in status_map.items():
                st = stats_map.get(name, {"cpu": "--", "mem": "--"})
                containers.append(
                    {
                        "name": name,
                        "image": info["image"],
                        "status": info["status"],
                        "cpu": st["cpu"],
                        "mem": st["mem"],
                    }
                )
            return True, containers
        except Exception:
            return False, []


class SystemCollector:
    """Zero-subprocess Linux /proc and /sys telemetry collector."""

    def __init__(self):
        self._hostname = socket.gethostname()
        self._page_size = os.sysconf("SC_PAGE_SIZE")
        self._num_cpus = os.cpu_count() or 1

        # Delta baselines
        self._prev_cpu_idle = 0
        self._prev_cpu_total = 0
        self._prev_net_rx = 0
        self._prev_net_tx = 0
        self._prev_net_time = 0.0
        self._prev_proc_times = {}

        # Discover static hardware sensor paths once at startup
        self._thermal_primary, self._thermal_fallbacks = self._discover_thermal_sensors()
        self._battery_info = self._discover_battery()

    def _discover_thermal_sensors(self):
        candidates = []  # (priority, path)
        fallbacks = []

        # 1. Check /sys/class/thermal/thermal_zone*
        thermal_base = "/sys/class/thermal"
        if os.path.isdir(thermal_base):
            try:
                entries = sorted(os.listdir(thermal_base))
            except OSError:
                entries = []
            for entry in entries:
                if not entry.startswith("thermal_zone"):
                    continue
                zone_path = os.path.join(thermal_base, entry)
                type_path = os.path.join(zone_path, "type")
                temp_path = os.path.join(zone_path, "temp")
                try:
                    with open(type_path, "r") as f:
                        ztype = f.read().strip().lower()
                    with open(temp_path, "r") as f:
                        val = int(f.read().strip()) / 1000.0
                    if not (0.0 < val < 130.0):
                        continue
                    if ztype == "x86_pkg_temp":
                        candidates.append((0, temp_path))
                    elif ztype in ("cpu_thermal", "soc_thermal", "k10temp", "coretemp"):
                        candidates.append((1, temp_path))
                    elif "pkg" in ztype or "core" in ztype or "cpu" in ztype:
                        candidates.append((2, temp_path))
                    elif "acpitz" in ztype:
                        candidates.append((4, temp_path))
                    else:
                        fallbacks.append(temp_path)
                except OSError:
                    continue
                except ValueError:
                    continue

        # 2. Check /sys/class/hwmon/hwmon* (essential for AMD k10temp/zenpower & Intel coretemp)
        hwmon_base = "/sys/class/hwmon"
        if os.path.isdir(hwmon_base):
            try:
                hwmons = sorted(os.listdir(hwmon_base))
            except OSError:
                hwmons = []
            for entry in hwmons:
                hdir = os.path.join(hwmon_base, entry)
                try:
                    with open(os.path.join(hdir, "name"), "r") as f:
                        hname = f.read().strip().lower()
                except OSError:
                    continue
                if hname not in ("coretemp", "k10temp", "zenpower", "cpu_thermal", "nct6775"):
                    continue
                temp_path = os.path.join(hdir, "temp1_input")
                try:
                    with open(temp_path, "r") as f:
                        val = int(f.read().strip()) / 1000.0
                    if 0.0 < val < 130.0:
                        candidates.append((1, temp_path))
                except (OSError, ValueError):
                    continue

        if candidates:
            candidates.sort(key=lambda item: item[0])
            return candidates[0][1], fallbacks
        return None, fallbacks

    def _discover_battery(self):
        base_path = "/sys/class/power_supply"
        if not os.path.isdir(base_path):
            return None
        try:
            entries = sorted(os.listdir(base_path))
        except OSError:
            return None
        for entry in entries:
            if not entry.startswith("BAT"):
                continue
            bat_path = os.path.join(base_path, entry)
            cap_path = os.path.join(bat_path, "capacity")
            status_path = os.path.join(bat_path, "status")
            if not (os.path.exists(cap_path) and os.path.exists(status_path)):
                continue

            full_path = None
            design_val = None
            for full_name, design_name in (
                ("energy_full", "energy_full_design"),
                ("charge_full", "charge_full_design"),
            ):
                f_path = os.path.join(bat_path, full_name)
                d_path = os.path.join(bat_path, design_name)
                if os.path.exists(f_path) and os.path.exists(d_path):
                    try:
                        with open(d_path, "r") as df:
                            d_val = int(df.read().strip())
                        if d_val > 0:
                            full_path = f_path
                            design_val = d_val
                            break
                    except (OSError, ValueError):
                        pass

            return {
                "capacity_path": cap_path,
                "status_path": status_path,
                "full_path": full_path,
                "design_val": design_val,
            }
        return None

    def prime(self):
        """Initialize delta baselines before the first real sample."""
        self._read_cpu_delta()
        self._read_net_speed()
        self._scan_processes(0, 1)

    def _read_cpu_delta(self):
        with open("/proc/stat", "r") as f:
            line = f.readline()
        fields = [int(col) for col in line.split()[1:]]
        idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
        total = sum(fields)

        diff_idle = idle - self._prev_cpu_idle
        diff_total = total - self._prev_cpu_total
        self._prev_cpu_idle = idle
        self._prev_cpu_total = total

        if diff_total <= 0:
            return 0.0, 0
        pct = (1.0 - diff_idle / diff_total) * 100.0
        return round(max(0.0, min(100.0, pct)), 1), diff_total

    def _read_uptime_and_load(self):
        with open("/proc/uptime", "r") as f:
            uptime_sec = float(f.read().split()[0])
        days = int(uptime_sec // 86400)
        hours = int((uptime_sec % 86400) // 3600)
        mins = int((uptime_sec % 3600) // 60)
        uptime_str = f"{days}d {hours}h {mins}m" if days > 0 else f"{hours}h {mins}m"

        with open("/proc/loadavg", "r") as f:
            loads = f.read().split()[:3]
        return {
            "hostname": self._hostname,
            "uptime": uptime_str,
            "load": ", ".join(loads),
        }

    def _read_cpu_temp(self):
        if self._thermal_primary:
            try:
                with open(self._thermal_primary, "r") as f:
                    val = int(f.read().strip()) / 1000.0
                if 0.0 < val < 130.0:
                    return round(val, 1)
            except (OSError, ValueError):
                pass

        if self._thermal_fallbacks:
            temps = []
            for path in self._thermal_fallbacks:
                try:
                    with open(path, "r") as f:
                        val = int(f.read().strip()) / 1000.0
                    if 10.0 < val < 120.0:
                        temps.append(val)
                except (OSError, ValueError):
                    continue
            if temps:
                return round(max(temps), 1)
        return None

    def _read_mem_usage(self):
        total_kb = None
        avail_kb = None
        free_kb = 0
        buffers_kb = 0
        cached_kb = 0
        with open("/proc/meminfo", "r") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    total_kb = int(line.split()[1])
                elif line.startswith("MemAvailable:"):
                    avail_kb = int(line.split()[1])
                elif line.startswith("MemFree:"):
                    free_kb = int(line.split()[1])
                elif line.startswith("Buffers:"):
                    buffers_kb = int(line.split()[1])
                elif line.startswith("Cached:"):
                    cached_kb = int(line.split()[1])
                if total_kb is not None and avail_kb is not None:
                    break

        if total_kb is None or total_kb <= 0:
            total_kb = 1
        if avail_kb is None:
            avail_kb = free_kb + buffers_kb + cached_kb

        used_kb = max(0, total_kb - avail_kb)
        mem = {
            "used_gb": round(used_kb / 1048576.0, 2),
            "total_gb": round(total_kb / 1048576.0, 2),
            "percent": round((used_kb / total_kb) * 100.0, 1),
        }
        return mem, total_kb * 1024

    def _read_disk_usage(self):
        st = os.statvfs("/")
        total = st.f_blocks * st.f_frsize
        free = st.f_bavail * st.f_frsize
        used = (st.f_blocks - st.f_bfree) * st.f_frsize
        total_avail = used + free
        percent = (used / total_avail) * 100.0 if total_avail > 0 else 0.0
        return {
            "used_gb": round(used / 1073741824.0, 1),
            "total_gb": round(total / 1073741824.0, 1),
            "percent": round(percent, 1),
        }

    def _read_battery_status(self):
        info = self._battery_info
        if info is None:
            return None
        try:
            with open(info["capacity_path"], "r") as f:
                capacity = int(f.read().strip())
            with open(info["status_path"], "r") as f:
                status = f.read().strip()

            health = None
            if info["full_path"] and info["design_val"]:
                try:
                    with open(info["full_path"], "r") as ff:
                        full_val = int(ff.read().strip())
                    health = round((full_val / info["design_val"]) * 100.0, 1)
                except (OSError, ValueError):
                    pass

            return {"capacity": capacity, "status": status, "health": health}
        except (OSError, ValueError):
            return None

    def _read_net_speed(self):
        now = time.monotonic()
        rx_bytes = 0
        tx_bytes = 0
        with open("/proc/net/dev", "r") as f:
            next(f, None)
            next(f, None)
            for line in f:
                if ":" not in line:
                    continue
                iface, rest = line.split(":", 1)
                iface = iface.strip()
                # ループバック・Docker仮想ブリッジ・veth・Tailscale仮想IFの二重カウントを除外
                if iface == "lo" or iface.startswith(("docker", "br-", "veth", "tailscale")):
                    continue
                parts = rest.split()
                if len(parts) >= 9:
                    rx_bytes += int(parts[0])
                    tx_bytes += int(parts[8])

        if self._prev_net_time == 0.0:
            self._prev_net_rx = rx_bytes
            self._prev_net_tx = tx_bytes
            self._prev_net_time = now
            return {"rx_mbps": 0.0, "tx_mbps": 0.0}

        dt = now - self._prev_net_time
        self._prev_net_time = now
        diff_rx = rx_bytes - self._prev_net_rx
        diff_tx = tx_bytes - self._prev_net_tx
        self._prev_net_rx = rx_bytes
        self._prev_net_tx = tx_bytes

        if dt <= 0.0:
            return {"rx_mbps": 0.0, "tx_mbps": 0.0}

        rx_mbps = round(max(0.0, (diff_rx * 8.0) / dt / 1_000_000.0), 2)
        tx_mbps = round(max(0.0, (diff_tx * 8.0) / dt / 1_000_000.0), 2)
        return {"rx_mbps": rx_mbps, "tx_mbps": tx_mbps}

    def _scan_processes(self, diff_cpu_total, mem_total_bytes):
        """Read /proc/<pid>/stat directly for real-time interval CPU% and RSS MEM%."""
        prev = self._prev_proc_times
        curr = {}
        results = []

        cpu_scale = (self._num_cpus * 100.0 / diff_cpu_total) if diff_cpu_total > 0 else 0.0
        mem_scale = (self._page_size * 100.0 / mem_total_bytes) if mem_total_bytes > 0 else 0.0

        try:
            with os.scandir("/proc") as it:
                for entry in it:
                    pid_str = entry.name
                    if not pid_str.isdigit():
                        continue
                    try:
                        with open(f"/proc/{pid_str}/stat", "rb") as f:
                            data = f.read()
                    except OSError:
                        continue

                    lp = data.find(b"(")
                    rp = data.rfind(b")")
                    if lp == -1 or rp == -1 or rp <= lp:
                        continue

                    rest = data[rp + 2 :].split()
                    if len(rest) <= 21:
                        continue

                    proc_ticks = int(rest[11]) + int(rest[12])
                    starttime = int(rest[19])
                    rss_pages = int(rest[21])

                    key = (pid_str, starttime)
                    curr[key] = proc_ticks

                    if cpu_scale > 0.0 and key in prev:
                        delta = proc_ticks - prev[key]
                        cpu_pct = delta * cpu_scale if delta > 0 else 0.0
                    else:
                        cpu_pct = 0.0

                    mem_pct = rss_pages * mem_scale if rss_pages > 0 else 0.0
                    comm = data[lp + 1 : rp].decode("utf-8", "replace")
                    results.append((cpu_pct, mem_pct, pid_str, comm))
        except OSError:
            pass

        self._prev_proc_times = curr
        top = heapq.nlargest(10, results, key=lambda x: (x[0], x[1]))
        return [
            {
                "pid": pid_str,
                "name": comm,
                "cpu": f"{cpu_pct:.1f}",
                "mem": f"{mem_pct:.1f}",
            }
            for cpu_pct, mem_pct, pid_str, comm in top
        ]

    def sample(self, docker_containers):
        cpu_pct, diff_cpu_total = self._read_cpu_delta()
        mem, mem_total_bytes = self._read_mem_usage()
        return {
            "sys": self._read_uptime_and_load(),
            "cpu": cpu_pct,
            "temp": self._read_cpu_temp(),
            "mem": mem,
            "disk": self._read_disk_usage(),
            "battery": self._read_battery_status(),
            "net": self._read_net_speed(),
            "processes": self._scan_processes(diff_cpu_total, mem_total_bytes),
            "docker": docker_containers,
        }


class TelemetryHub:
    """Single shared on-demand collector that broadcasts pre-encoded SSE frames to all clients."""

    def __init__(self, interval=DEFAULT_INTERVAL):
        self._interval = max(0.5, interval)
        self._collector = SystemCollector()
        self._docker = DockerCollector(interval=DOCKER_INTERVAL)

        self._cond = threading.Condition()
        self._clients = 0
        self._seq = 0
        self._latest_frame = None
        self._last_sample_time = 0.0
        self._history = deque(maxlen=HISTORY_MAXLEN)
        self._stop = False

        self._thread = threading.Thread(
            target=self._run, name="telemetry-hub", daemon=True
        )
        self._thread.start()

    def stop(self):
        with self._cond:
            self._stop = True
            self._cond.notify_all()
        self._docker.stop()

    def subscribe(self):
        """Register an SSE client and return initial (init_frame, latest_frame, seq)."""
        with self._cond:
            self._clients += 1
            stale = (
                self._last_sample_time == 0.0
                or (time.monotonic() - self._last_sample_time) > max(10.0, self._interval * 5.0)
            )
            if stale:
                self._history.clear()
                self._latest_frame = None

            if self._clients == 1:
                self._docker.set_active(True)
                self._cond.notify_all()

            init_frame = None
            if len(self._history) > 1:
                # Exclude the newest point since _latest_frame will be sent immediately after
                prev_points = list(self._history)[:-1]
                init_payload = {
                    "cpu": [item[0] for item in prev_points],
                    "rx": [item[1] for item in prev_points],
                    "tx": [item[2] for item in prev_points],
                }
                init_frame = (
                    f"event: init\ndata: {json.dumps(init_payload, separators=(',', ':'))}\n\n"
                ).encode("utf-8")

            return init_frame, self._latest_frame, self._seq

    def unsubscribe(self):
        with self._cond:
            self._clients = max(0, self._clients - 1)
            if self._clients == 0:
                self._docker.set_active(False)

    def wait_next(self, last_seq, timeout=15.0):
        """Wait until a newer frame is published or timeout elapses."""
        with self._cond:
            if self._seq == last_seq and not self._stop:
                self._cond.wait(timeout=timeout)
            if self._stop:
                return None, self._seq, True
            if self._seq == last_seq:
                return None, self._seq, False
            return self._latest_frame, self._seq, False

    def _run(self):
        primed = False
        while True:
            with self._cond:
                while self._clients == 0 and not self._stop:
                    self._cond.wait()
                if self._stop:
                    return

            now = time.monotonic()
            # Prime delta counters on cold start or after long idle period
            if not primed or (now - self._last_sample_time > max(10.0, self._interval * 5.0)):
                self._collector.prime()
                primed = True
                time.sleep(0.2)

            tick_start = time.monotonic()
            payload = self._collector.sample(self._docker.snapshot())
            frame = (
                f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"
            ).encode("utf-8")

            with self._cond:
                self._latest_frame = frame
                self._last_sample_time = time.monotonic()
                self._history.append(
                    (payload["cpu"], payload["net"]["rx_mbps"], payload["net"]["tx_mbps"])
                )
                self._seq += 1
                self._cond.notify_all()

            deadline = tick_start + self._interval
            with self._cond:
                while not self._stop and self._clients > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        break
                    self._cond.wait(timeout=remaining)
                if self._stop:
                    return


class MonitorServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, handler_cls, assets, hub):
        self.assets = assets
        self.hub = hub
        super().__init__(server_address, handler_cls)


class MonitorHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _serve_static(self, url_path, head_only=False):
        asset = self.server.assets.get(url_path)
        if asset is None:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        if self.headers.get("If-None-Match") == asset["etag"]:
            self.send_response(304)
            self.send_header("ETag", asset["etag"])
            self.send_header("Cache-Control", asset["cache_control"])
            self.end_headers()
            return

        accept_enc = self.headers.get("Accept-Encoding", "")
        use_gzip = asset["gzip"] is not None and "gzip" in accept_enc
        body = asset["gzip"] if use_gzip else asset["raw"]

        self.send_response(200)
        self.send_header("Content-Type", asset["content_type"])
        self.send_header("Content-Length", str(len(body)))
        self.send_header("ETag", asset["etag"])
        self.send_header("Cache-Control", asset["cache_control"])
        if asset["gzip"] is not None:
            self.send_header("Vary", "Accept-Encoding")
        if use_gzip:
            self.send_header("Content-Encoding", "gzip")
        self.end_headers()
        if not head_only:
            self.wfile.write(body)

    def do_HEAD(self):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/index.html"):
            self._serve_static("/", head_only=True)
        elif path in ("/favicon.svg", "/favicon.ico"):
            self._serve_static(path, head_only=True)
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/index.html"):
            self._serve_static("/")
        elif path in ("/favicon.svg", "/favicon.ico"):
            self._serve_static(path)
        elif path == "/stream":
            self._serve_stream()
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def _serve_stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-transform")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        hub = self.server.hub
        init_frame, latest_frame, last_seq = hub.subscribe()
        try:
            self.wfile.write(b"retry: 3000\n\n")
            if init_frame is not None:
                self.wfile.write(init_frame)
            if latest_frame is not None:
                self.wfile.write(latest_frame)
            self.wfile.flush()

            while True:
                frame, seq, stopped = hub.wait_next(last_seq, timeout=15.0)
                if stopped:
                    break
                if frame is not None:
                    last_seq = seq
                    self.wfile.write(frame)
                    self.wfile.flush()
                else:
                    # SSE keep-alive comment to detect broken connections early
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            hub.unsubscribe()
            self.close_connection = True

    def log_message(self, format, *args):
        pass


def main():
    parser = argparse.ArgumentParser(description="Lightweight Linux Server Monitoring HTTP Server")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Bind address (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Port number (default: {DEFAULT_PORT})")
    parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL,
        help=f"Sampling interval in seconds (default: {DEFAULT_INTERVAL})",
    )
    args = parser.parse_args()

    assets = StaticAssetCache(
        {
            "/": (
                os.path.join(BASE_DIR, "index.html"),
                "text/html; charset=utf-8",
                "no-cache",
                True,
            ),
            "/favicon.svg": (
                os.path.join(BASE_DIR, "favicon.svg"),
                "image/svg+xml",
                "public, max-age=86400",
                True,
            ),
            "/favicon.ico": (
                os.path.join(BASE_DIR, "favicon.ico"),
                "image/x-icon",
                "public, max-age=86400",
                False,
            ),
        }
    )
    hub = TelemetryHub(interval=args.interval)
    server = MonitorServer((args.host, args.port), MonitorHandler, assets, hub)

    def _handle_sigterm(signum, frame):
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_sigterm)

    print(f"Monitoring server running on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        hub.stop()
        server.server_close()


if __name__ == "__main__":
    main()
