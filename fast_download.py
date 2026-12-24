"""Multi-threaded range downloader (Windows exe friendly).

Usage:
    fast_download.exe <URL> [output_path]
    fast_download.exe            # interactive prompt

Features: 20 parallel Range connections, auto retry + signed-URL refresh,
progress display, size / ZIP integrity check and SHA256.
"""

import concurrent.futures
import hashlib
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
import zipfile

WORKERS = 20
CHUNK = 2 * 1024 * 1024
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
PRINT_LOCK = threading.Lock()
done_bytes = 0
start_time = time.time()


def http_get(url, headers=None, timeout=90):
    hdr = {"User-Agent": UA}
    if headers:
        hdr.update(headers)
    req = urllib.request.Request(url, headers=hdr)
    return urllib.request.urlopen(req, timeout=timeout)


def guess_name(url, content_disposition):
    if content_disposition:
        m = re.search(r"filename\*=UTF-8''([^;]+)", content_disposition, re.I)
        if m:
            return urllib.parse.unquote(m.group(1))
        m = re.search(r'filename="?([^";]+)"?', content_disposition, re.I)
        if m:
            return os.path.basename(m.group(1).strip())
    path = urllib.parse.urlparse(url).path
    name = os.path.basename(urllib.parse.unquote(path))
    return name or "download.bin"


def probe(url):
    """Return (final_url, total_size, range_supported, filename)."""
    with http_get(url, {"Range": "bytes=0-0"}, timeout=60) as r:
        final_url = r.geturl()
        cd = r.headers.get("Content-Disposition", "")
        name = guess_name(final_url, cd)
        cr = r.headers.get("Content-Range", "")
        m = re.search(r"bytes\s+0-0/(\d+)", cr)
        if r.status == 206 and m:
            return final_url, int(m.group(1)), True, name
        length = r.headers.get("Content-Length")
        total = int(length) if length and length.isdigit() else None
        return final_url, total, False, name


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def verify(path, total):
    size = os.path.getsize(path)
    if total is not None and size != total:
        print(f"SIZE MISMATCH: {size} != {total}", flush=True)
        return False
    print(f"size check: {size} bytes OK", flush=True)
    if path.lower().endswith(".zip"):
        try:
            with zipfile.ZipFile(path) as z:
                bad = z.testzip()
            print("zip integrity:", "OK" if bad is None else f"BAD: {bad}", flush=True)
            if bad is not None:
                return False
        except Exception as e:
            print("zip check failed:", e, flush=True)
            return False
    print("SHA256:", sha256_of(path), flush=True)
    return True


def single_stream(url, out, total):
    print("server does not support Range; using single connection", flush=True)
    with http_get(url) as r, open(out, "wb") as f:
        while True:
            block = r.read(256 * 1024)
            if not block:
                break
            f.write(block)


def main():
    global done_bytes, start_time, interactive
    args = sys.argv[1:]
    interactive = len(args) == 0
    if interactive:
        print("=== Fast Downloader (multi-threaded) ===")
        url = input("Enter download URL: ").strip()
        if not url:
            print("No URL given.")
            return interactive
        out = input("Save as [Enter = auto filename]: ").strip()
    else:
        url = args[0].strip()
        out = args[1].strip() if len(args) > 1 else ""

    if not url.lower().startswith(("http://", "https://")):
        print("URL must start with http:// or https://")
        return

    print("Probing URL...", flush=True)
    signed_url, total, range_ok, auto_name = probe(url)
    out = out or os.path.join(os.getcwd(), auto_name)
    out = os.path.abspath(out)
    print("file:", out, flush=True)
    if total is not None:
        print(f"size: {total / 1048576:.1f} MB  range: {'yes' if range_ok else 'no'}", flush=True)

    if os.path.isfile(out) and (total is None or os.path.getsize(out) == total) and total is not None:
        if verify(out, total):
            print("File already complete, nothing to download.", flush=True)
            return

    start_time = time.time()
    os.makedirs(os.path.dirname(out), exist_ok=True)

    if not range_ok or total is None:
        single_stream(signed_url, out, total)
        if verify(out, None):
            print(f"DONE in {time.time() - start_time:.1f}s", flush=True)
        return

    if os.path.isfile(out):
        os.remove(out)
    with open(out, "wb") as f:
        f.truncate(total)

    count = (total + CHUNK - 1) // CHUNK
    print(f"downloading {count} chunks with {WORKERS} threads...", flush=True)

    def fetch_chunk(idx):
        global done_bytes
        start = idx * CHUNK
        end = min(start + CHUNK - 1, total - 1)
        need = end - start + 1
        target = signed_url
        for attempt in range(8):
            try:
                with http_get(target, {"Range": f"bytes={start}-{end}"}, timeout=90) as r:
                    data = r.read()
                if len(data) != need:
                    raise IOError(f"short read {len(data)} != {need}")
                with open(out, "r+b") as f:
                    f.seek(start)
                    f.write(data)
                with PRINT_LOCK:
                    done_bytes += need
                    el = max(time.time() - start_time, 0.01)
                    if done_bytes >= total or done_bytes % (20 * 1024 * 1024) < CHUNK:
                        pct = done_bytes / total * 100
                        print(f"{pct:5.1f}%  {done_bytes/1048576:.1f}/{total/1048576:.1f} MB  "
                              f"{done_bytes/el/1024:.0f} KB/s  elapsed {el:.0f}s", flush=True)
                return True
            except Exception as e:
                if attempt == 7:
                    with PRINT_LOCK:
                        print(f"FAILED chunk {idx}: {e}", flush=True)
                    return False
                time.sleep(min(1 + attempt, 5))
                try:
                    target = probe(url)[0]
                except Exception:
                    pass
        return False

    with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as ex:
        results = list(ex.map(fetch_chunk, range(count)))
    if not all(results):
        print("DOWNLOAD INCOMPLETE", flush=True)
        return
    if verify(out, total):
        print(f"DONE in {time.time() - start_time:.1f}s", flush=True)


if __name__ == "__main__":
    interactive = False
    try:
        main()
    except Exception as exc:
        print("ERROR:", exc, flush=True)
    if interactive:
        try:
            input("Press Enter to exit...")
        except Exception:
            pass
