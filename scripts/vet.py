"""Check Go diagnostics for benchmark/migration tooling."""
import os
import subprocess
import sys

if "orbstack" not in os.uname().release.lower():sys.exit("Run in OrbStack Linux")
subprocess.run(["go","vet","-mod=readonly","./..."],cwd="bench",check=True)
