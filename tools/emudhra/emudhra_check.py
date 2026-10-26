"""Check a Python environment for the eMudhra / emSign CA issue.

Run with the interpreter you want to test, for example:
    python emudhra_check.py
    uv run python emudhra_check.py
    docker exec -i <container> python - < emudhra_check.py
"""

import asyncio
import importlib.metadata as md
import os
import pathlib
import site
import urllib.request

URL = "https://dv-g3b-emudhra.we-have-a-problem.com"
BAD_LABELS = (b"emSign ECC Root CA - G3", b"AAA Certificate Services")

print("== Versions (need pip >= 26.2.2, certifi >= 2026.10.19)")
for pkg in ("pip", "certifi", "grpcio", "botocore", "httplib2"):
    try:
        print(f"  {pkg} {md.version(pkg)}")
    except md.PackageNotFoundError:
        pass

print("\n== Which bundle each library uses")
try:
    from botocore.httpsession import get_cert_path
    print("  botocore:", get_cert_path(True))
except ImportError:
    pass
try:
    import httplib2.certs
    print("  httplib2:", httplib2.certs.where())
except ImportError:
    pass
print("  GRPC_DEFAULT_SSL_ROOTS_FILE_PATH:",
      os.environ.get("GRPC_DEFAULT_SSL_ROOTS_FILE_PATH", "(not set)"))

print("\n== Bundles in site-packages that still contain an affected root")
found = False
for sp in site.getsitepackages():
    for p in pathlib.Path(sp).rglob("*"):
        if p.suffix not in {".pem", ".crt", ".txt"} or not p.is_file():
            continue
        try:
            data = p.read_bytes()
        except OSError:
            continue
        if any(label in data for label in BAD_LABELS):
            print("  ", p)
            found = True
if not found:
    print("  none")

print(f"\n== Connection tests against {URL} (all should be rejected)")


def t(name, fn):
    try:
        fn()
        print(f"  {name}: CONNECTED (still trusts the bad chain)")
    except Exception as e:
        print(f"  {name}: rejected: {type(e).__name__}: {str(e)[:100]}")


t("urllib (stdlib)", lambda: urllib.request.urlopen(URL, timeout=10))
try:
    import requests
    t("requests", lambda: requests.get(URL, timeout=10))
except ImportError:
    pass
try:
    import httpx
    t("httpx", lambda: httpx.get(URL, timeout=10))
except ImportError:
    pass
try:
    import urllib3
    t("urllib3", lambda: urllib3.PoolManager().request(
        "GET", URL, timeout=10, retries=False))
except ImportError:
    pass
try:
    import aiohttp

    async def _aiohttp():
        async with aiohttp.ClientSession() as s:
            async with s.get(URL):
                pass

    t("aiohttp", lambda: asyncio.run(_aiohttp()))
except ImportError:
    pass
