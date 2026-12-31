"""Run the pinned upstream compliance runner on a fresh three-copy cluster."""
from cluster import ROOT, main
import os
import tenancy
import subprocess


HANDOFF = os.getenv("ZM_COMPAT_HANDOFF") == "1"


def compliance(c):
    c.cfg["write_mode"] = os.getenv("ZM_COMPAT_WRITE_MODE", "quorum")
    if HANDOFF:
        c.configure_offline_owner()
    else:
        c.config()
    mode = os.environ.get("ZM_COMPLIANCE_MODE", "native")
    flags = ["--no-zerolang"] if mode == "rust" else []
    for n in c.stores:
        c.start(n, "--bootstrap", *flags)
    c.start(c.inserts[0], *flags)
    c.wait()
    # The pinned Go runner starts select-0 on our management listener.
    addr = c.cfg["transport"]["management"]["select-0"]
    c.reservations.pop(int(addr.rsplit(":", 1)[1])).close()
    subprocess.run(["bash", ROOT/"tests/compat/compliance.sh",
                    os.environ["ZMBASE"]+"/sources/compliance", c.binary],
                   env={**os.environ, "ZM_COMPLIANCE_BEARER": tenancy.bearer(), "ZM_COMPLIANCE_DEPLOYMENT": str(c.path),
                        "ZM_COMPLIANCE_INSERT": c.urls[c.inserts[0]][7:]}, check=True)
    if HANDOFF:
        total = c.committed_handoffs()
        assert total > 0, "no spare delivered the compliance input"
        print("verified W3 replacement writes", total)
    if c.cfg["write_mode"] == "async":
        print("verified RF3 input application, buffered requests",c.wait_ingress(c.inserts[0]))


if __name__ == "__main__":
    main(compliance, extra=int(HANDOFF))
