"""Temporary proof driver (wine2e branch only, never merges).

1. Mechanism probe: three child shapes, interleaved, through the real WinPtyBridge.
2. The real test, main's copy vs this branch's, alternated, via scripts/run_tests.sh
   with file retries off, so every failure is a first-attempt failure.
"""
import json, multiprocessing, os, re, subprocess, sys

def burn():
    while True:
        pass

PROBE = r'''
import asyncio, json, os, sys, tempfile, time
from pathlib import Path
from hermes_cli.win_pty_bridge import WinPtyBridge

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
    stay = arm.startswith("stay")
    script = ("import os, time\n"
              f"while not os.path.exists({str(released)!r}): time.sleep(0.05)\n"
              "print('SURVI' + 'VED', flush=True)\n")
    if stay:
        script += f"while not os.path.exists({str(finished)!r}): time.sleep(0.05)\n"
    bridge = WinPtyBridge.spawn([sys.executable, "-c", script])
    try:
        ok = True
        if arm.endswith("paste"):
            paste = b"".join(b"%05d %s\r" % (n, b"x" * 57) for n in range(16384))
            ok = await asyncio.wait_for(bridge.write(paste, timeout=None), timeout=30.0)
        t = time.monotonic(); released.touch()
        out, end = await asyncio.to_thread(read_until, bridge, b"SURVIVED", 15.0)
        return {"arm": arm, "write_ok": ok, "got": b"SURVIVED" in out, "nbytes": len(out),
                "end": end, "ms": round((time.monotonic() - t) * 1000),
                "alive_at_end": bridge._proc.isalive()}
    finally:
        released.touch(); finished.touch(); bridge.close()

async def main(n):
    arms = ["exit_paste", "exit_nopaste", "stay_paste"]
    for i in range(n):
        for arm in arms:
            with tempfile.TemporaryDirectory() as d:
                r = await one(arm, Path(d)); r["i"] = i
                print("PROBE " + json.dumps(r), flush=True)

asyncio.run(main(int(sys.argv[1])))
'''

def main():
    load = os.environ["PROOF_LOAD"] == "loaded"
    burners = []
    if load:
        burners = [multiprocessing.Process(target=burn, daemon=True) for _ in range(os.cpu_count() * 2)]
        for b in burners:
            b.start()
    tag = f"runner={os.environ.get('RUNNER_ARCH')} load={load} cpus={os.cpu_count()} burners={len(burners)}"
    print("JOB " + tag, flush=True)

    # 1. mechanism probe
    probe = subprocess.run([sys.executable, "-c", PROBE, os.environ.get("PROOF_PROBE_N", "30")],
                           capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1500)
    rows = [json.loads(l[6:]) for l in probe.stdout.splitlines() if l.startswith("PROBE ")]
    for r in rows:
        print("PROBE", json.dumps(r), flush=True)
    if probe.returncode:
        print("PROBE stderr:", probe.stderr[-4000:], flush=True)
    for arm in ("exit_paste", "exit_nopaste", "stay_paste"):
        a = [r for r in rows if r["arm"] == arm]
        lost = [r for r in a if not r["got"]]
        print(f"PROBE_SUMMARY {tag} arm={arm} n={len(a)} lost={len(lost)} "
              f"lost_ends={sorted(set(r['end'] for r in lost))} lost_nbytes={sorted(set(r['nbytes'] for r in lost))}", flush=True)

    # 2. the real test, main's copy vs head, alternated
    res = {"base": [0, 0], "head": [0, 0]}
    files = {"base": "tests/hermes_cli/test_win_pty_bridge_mainbase.py", "head": "tests/hermes_cli/test_win_pty_bridge.py"}
    for i in range(int(os.environ.get("PROOF_RUNS", "10"))):
        for leg in ("base", "head"):
            r = subprocess.run([os.environ["BASH_EXE"], "scripts/run_tests.sh", "--file-retries", "0", files[leg],
                                "--", "-m", "platforms and not integration", "-v", "--tb=line", "-k", "lands_at_once"],
                               capture_output=True, text=True, encoding="utf-8", errors="replace")
            m = re.search(r"=== Summary:.*", r.stdout)
            good = r.returncode == 0 and bool(m and re.search(r" [1-9]\d* tests passed, 0 failed", m.group(0)))
            res[leg][0 if good else 1] += 1
            print(f"RUN {i} leg={leg} exit={r.returncode} summary={m.group(0) if m else None}", flush=True)
            if not good:
                print(r.stdout[-2500:], flush=True)
    for leg, (p, f) in res.items():
        print(f"RESULT {tag} leg={leg} passed={p} failed={f}", flush=True)
    for b in burners:
        b.terminate()

if __name__ == "__main__":
    main()
