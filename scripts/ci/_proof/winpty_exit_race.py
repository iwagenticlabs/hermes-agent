"""Temporary proof driver v2 (wine2e branch only, never merges).

Instruments pywinpty's socket-feeding reader thread to record WHY the output
stream ended, across child shapes, serial and with parallel spawners.
"""
import json, multiprocessing, os, subprocess, sys

def burn():
    while True:
        pass

PROBE = r'''
import asyncio, json, os, socket, sys, tempfile, time
from pathlib import Path
import winpty.ptyprocess as pp
from hermes_cli.win_pty_bridge import WinPtyBridge

EVENTS = {}
def _read_in_thread(address, pty, blocking):
    log = EVENTS.setdefault(id(pty), [])
    t0 = time.monotonic()
    ms = lambda: round((time.monotonic() - t0) * 1000)
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client.connect(address)
    n = 0
    while 1:
        try:
            data = pty.read(blocking=blocking)
            if n < 4:
                log.append(["data", ms(), len(data), data[:40]])
            n += 1
            try:
                client.send(bytes(data or '0011Ignore', 'utf-8'))
            except socket.error as e:
                log.append(["send_error", ms(), repr(e)]); break
            if pty.iseof():
                log.append(["iseof", ms(), pty.isalive()])
                try: client.send(b'')
                except socket.error: pass
                break
        except Exception as e:
            log.append(["exception", ms(), repr(e), pty.isalive()]); break
        time.sleep(1e-3)
    client.close()
pp._read_in_thread = _read_in_thread

import ctypes, gc
K = ctypes.windll.kernel32
MODE = sys.argv[3]
HAD_CONSOLE = bool(K.GetConsoleWindow())
if MODE == "ownconsole" and not HAD_CONSOLE:
    K.AllocConsole()
PREV = []

def read_until(bridge, needle, timeout):
    deadline = time.monotonic() + timeout
    buf = bytearray(); end = "timeout"
    while time.monotonic() < deadline:
        chunk = bridge.read(timeout=0.2)
        if chunk is None:
            end = "eof"; break
        buf.extend(chunk)
        if needle in buf:
            end = "found"; break
    return bytes(buf), end

async def one(arm, d):
    released, finished = d / "released", d / "finished"
    script = ("import os, time\n"
              f"while not os.path.exists({str(released)!r}): time.sleep(0.05)\n"
              "print('SURVI' + 'VED', flush=True)\n")
    if arm.startswith("stay"):
        script += f"while not os.path.exists({str(finished)!r}): time.sleep(0.05)\n"
    if MODE == "joingc" and PREV:
        old = PREV.pop()
        old._proc._thread.join(15)
        del old
        gc.collect()
    PREV.clear()
    t_spawn = time.monotonic()
    bridge = WinPtyBridge.spawn([sys.executable, "-c", script])
    PREV.append(bridge)
    try:
        ok = True
        if arm.endswith("paste"):
            paste = b"".join(b"%05d %s\r" % (n, b"x" * 57) for n in range(16384))
            ok = await asyncio.wait_for(bridge.write(paste, timeout=None), timeout=30.0)
        t = time.monotonic(); released.touch()
        out, end = await asyncio.to_thread(read_until, bridge, b"SURVIVED", 15.0)
        r = {"arm": arm, "write_ok": ok, "got": b"SURVIVED" in out, "nbytes": len(out), "end": end,
             "ms_from_release": round((time.monotonic() - t) * 1000),
             "release_ms_after_spawn": round((t - t_spawn) * 1000),
             "alive_at_end": bridge._proc.isalive(), "mode": MODE, "had_console": HAD_CONSOLE,
             "console_now": bool(K.GetConsoleWindow())}
        if not r["got"]:
            r["events"] = EVENTS.get(id(bridge._proc.pty))
        return r
    finally:
        released.touch(); finished.touch(); bridge.close()
        EVENTS.pop(id(bridge._proc.pty), None)
        del bridge

async def main(n, worker):
    arms = ["stay_nopaste", "exit_paste"]
    for i in range(n):
        for arm in arms:
            with tempfile.TemporaryDirectory() as d:
                r = await one(arm, Path(d)); r["i"] = i; r["w"] = worker
                print("PROBE " + json.dumps(r), flush=True)

asyncio.run(main(int(sys.argv[1]), sys.argv[2]))
'''

def main():
    load = os.environ["PROOF_LOAD"]
    burners = []
    if load == "loaded":
        burners = [multiprocessing.Process(target=burn, daemon=True) for _ in range(os.cpu_count() * 2)]
        for b in burners:
            b.start()
    workers = int(os.environ.get("PROOF_WORKERS", "1"))
    n = os.environ.get("PROOF_PROBE_N", "40")
    tag = f"runner={os.environ.get('RUNNER_ARCH')} load={load} workers={workers} n={n}"
    print("JOB " + tag, flush=True)
    rows = []
    for mode in ("base", "joingc", "ownconsole"):
      procs = [subprocess.Popen([sys.executable, "-c", PROBE, n, str(w), mode], stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
             for w in range(workers)]
      for p in procs:
        out, err = p.communicate(timeout=2400)
        rows += [json.loads(l[6:]) for l in out.splitlines() if l.startswith("PROBE ")]
        if p.returncode:
            print("PROBE stderr:", err[-3000:], flush=True)
    for r in [r for r in rows if not r["got"]][:6]:
        print("LOST", json.dumps(r), flush=True)
    for mode in ("base", "joingc", "ownconsole"):
        for arm in ("stay_nopaste", "exit_paste"):
            a = [r for r in rows if r["arm"] == arm and r["mode"] == mode]
            lost = [r for r in a if not r["got"]]
            hc = sorted(set((r["had_console"], r["console_now"]) for r in a))
            print(f"PROBE_SUMMARY {tag} mode={mode} arm={arm} n={len(a)} lost={len(lost)} console(had,now)={hc}", flush=True)
    for b in burners:
        b.terminate()

if __name__ == "__main__":
    main()
