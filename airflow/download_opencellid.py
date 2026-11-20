#!/usr/bin/env python3
"""Download OpenCellID cell-tower data (API key from OPENCELLID_API_KEY).

  --mode full   cell_towers.csv.gz, every cell worldwide   [default]
  --mode diff   daily differential for --date (default: yesterday UTC) -> <out>/diff/.
                Exits non-zero if it is not published yet, so Airflow retries.
"""
import argparse
import datetime as dt
import gzip
import os
import shutil
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE_URL = "https://opencellid.org/ocid/downloads"
DIFF_NAME = "OCID-diff-cell-export-{day:%Y-%m-%d}-T000000.csv.gz"
OUT_DIR = Path("/data")


def build_opener():
    ctx = ssl.create_default_context()
    ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
    extra_ca = os.environ.get("OPENCELLID_CA_BUNDLE", "/certs/corp-ca.pem")
    if os.path.isfile(extra_ca):
        ctx.load_verify_locations(cafile=extra_ca)
    return urllib.request.build_opener(urllib.request.HTTPSHandler(context=ctx))


OPENER = build_opener()


def fetch(token, dl_type, filename, dest, timeout=120):
    query = urllib.parse.urlencode({"token": token, "type": dl_type, "file": filename})
    req = urllib.request.Request(f"{BASE_URL}?{query}", headers={"User-Agent": "Mozilla/5.0"})
    tmp = dest.with_suffix(dest.suffix + ".part")
    try:
        with OPENER.open(req, timeout=timeout) as resp, open(tmp, "wb") as f:
            first = True
            while chunk := resp.read(1024 * 1024):
                if first:
                    first = False
                    if chunk[:2] != b"\x1f\x8b":  # not gzip -> the API answered with an error text
                        tmp.unlink(missing_ok=True)
                        msg = chunk[:200].decode("utf-8", "replace").strip()
                        raise RuntimeError(f"unexpected response: {msg}")
                f.write(chunk)
            if first:
                tmp.unlink(missing_ok=True)
                return "missing"
    except urllib.error.HTTPError as e:
        tmp.unlink(missing_ok=True)
        if e.code == 404:
            return "missing"
        if e.code in (401, 403):
            sys.exit(f"HTTP {e.code}: API key rejected or download quota exhausted.")
        if e.code == 429:
            sys.exit("HTTP 429: rate limit reached. Try again later (limits are per day).")
        raise
    tmp.replace(dest)
    return "ok"


def unpack(gz_path, force=False):
    out = gz_path.with_suffix("")
    if out.exists() and not force:
        print(f"  already unpacked: {out.name}")
        return out
    tmp = out.with_suffix(out.suffix + ".part")
    with gzip.open(gz_path, "rb") as src, open(tmp, "wb") as dst:
        shutil.copyfileobj(src, dst, 1024 * 1024)
    tmp.replace(out)
    print(f"  unpacked: {out.name} ({out.stat().st_size / 1e6:.1f} MB)")
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["full", "diff"], default="full")
    p.add_argument("--token", default=os.environ.get("OPENCELLID_API_KEY"))
    p.add_argument("--out", type=Path, default=OUT_DIR)
    p.add_argument("--date", type=dt.date.fromisoformat, help="diff date, YYYY-MM-DD (default: yesterday UTC)")
    p.add_argument("--no-unpack", action="store_true", help="keep only the .gz files")
    p.add_argument("--delete-gz", action="store_true", help="remove the .gz after unpacking")
    p.add_argument("--force", action="store_true",
                   help="download again even if the file already exists (fresh full dump)")
    args = p.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)

    def finish(gz):
        if args.no_unpack:
            return
        unpack(gz, force=args.force)
        if args.delete_gz:
            gz.unlink()

    def need_token():
        if not args.token:
            sys.exit("Set OPENCELLID_API_KEY or pass --token.")

    if args.mode == "diff":
        day = args.date or (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1))
        name = DIFF_NAME.format(day=day)
        diff_dir = args.out / "diff"
        diff_dir.mkdir(parents=True, exist_ok=True)
        dest = diff_dir / name
        if dest.exists() and not args.force:
            print(f"Already downloaded: {dest}")
        else:
            need_token()
            print(f"Downloading diff for {day} -> {dest}")
            if fetch(args.token, "diff", name, dest, timeout=600) != "ok":
                sys.exit(f"Diff {name} not available (not published yet?).")
        finish(dest)
        print("Done.")
        return

    dest = args.out / "cell_towers.csv.gz"
    if dest.exists() and not args.force:
        print(f"Already downloaded: {dest}")
    else:
        need_token()
        print(f"Downloading full database -> {dest}")
        if fetch(args.token, "full", "cell_towers.csv.gz", dest, timeout=600) != "ok":
            sys.exit("Not available.")
    finish(dest)
    print("Done.")


if __name__ == "__main__":
    main()
