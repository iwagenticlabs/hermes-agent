"""Temporary proof driver v4 (wine2e only): is the loopback RST pywinpty's or the host's?"""
import json, os, subprocess, sys

PROBE = r'''
import json, socket, sys, threading, time
import winpty.ptyprocess as pp
from winpty import PtyProcess

def pair():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0)); srv.listen(1)
    res = {}
    def feeder(addr):
        c = socket.socket(socket.AF_INET, socket.SOCK_STREAM); c.connect(addr)
        try:
            for i in range(12):
                c.send(b"x" * (4 if i == 0 else 19)); time.sleep(1e-3)
            res["ok"] = True
        except OSError as e:
            res["err"] = repr(e)
        c.close()
    t = threading.Thread(target=feeder, args=(srv.getsockname(),), daemon=True); t.start()
    conn, _ = srv.accept()
    return srv, conn, t, res

def run(arm, n):
    lost = 0; errs = {}
    for i in range(n):
        proc = None
        if arm == "pty_then_pair":
            proc = PtyProcess.spawn([sys.executable, "-c", "import time; time.sleep(30)"])
        srv, conn, t, res = pair()
        t.join(5)
        if "err" in res:
            lost += 1; errs[res["err"][:60]] = errs.get(res["err"][:60], 0) + 1
        conn.close(); srv.close()
        if proc is not None:
            proc.terminate(force=True)
    print("PROBE " + json.dumps({"arm": arm, "n": n, "lost": lost, "errs": errs}), flush=True)

run(sys.argv[1], int(sys.argv[2]))
'''

def main():
    workers = int(os.environ.get("PROOF_WORKERS", "8"))
    for arm, n in (("pair_only", "400"), ("pty_then_pair", "120")):
        procs = [subprocess.Popen([sys.executable, "-c", PROBE, arm, n], stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
                 for _ in range(workers)]
        tot = lost = 0; errs = {}
        for p in procs:
            out, err = p.communicate(timeout=1500)
            for l in out.splitlines():
                if l.startswith("PROBE "):
                    r = json.loads(l[6:]); tot += r["n"]; lost += r["lost"]
                    for k, v in r["errs"].items():
                        errs[k] = errs.get(k, 0) + v
            if p.returncode:
                print("stderr", err[-2000:], flush=True)
        print(f"PROBE_SUMMARY runner={os.environ.get('RUNNER_ARCH')} arm={arm} n={tot} lost={lost} errs={errs}", flush=True)

if __name__ == "__main__":
    main()
