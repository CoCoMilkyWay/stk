"""Cloudflare R2 → output/ 增量拉取 (r2_sync.py 推送的对端; 纯标准库, 只需 python3)

云端  = R2 桶 BUCKET 下的 PREFIX, 布局同本地 output/; 凭据见 CONFIG
比对  = 本地缺 → 新增; 大小不同 / mtime (秒) ≠ 云端 LastModified → 覆盖 (冲突以云端为准)
        落盘后 mtime 置为 LastModified, 下次即跳过; 只增不删, 本地多出的文件 (如重算的 features) 不动
落盘  = <文件>.tmp 写完校验大小 → 置 mtime → 改名; 中断只留 .tmp, 重跑时该文件整个重下

用法: python py/r2_pull.py
"""

import hashlib
import hmac
import os
import shutil
import threading
import time
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_EXCEPTION
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

# ============================================================================
# CONFIG  (直接改这里)
# ============================================================================
# R2 令牌 (对端只需 Object Read)
ENDPOINT = "https://2564a29a14f5af6be1c4fa3aa064175a.us.r2.cloudflarestorage.com"
ACCESS_KEY_ID = "f9ca88fe54ebda60fe3f7dff9682a839"
SECRET_ACCESS_KEY = "9dd4812308286e5228018da839961829af15b77899613a8aa66bfe1149ca4185"
BUCKET, PREFIX = "stk", "stk-output"

OUTPUT = Path(__file__).resolve().parent.parent / "output"
WORKERS = 16  # 并发下载文件数
PREVIEW = 20  # 覆盖清单最多打印条数

HOST = urlparse(ENDPOINT).netloc
NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"
EMPTY_SHA = hashlib.sha256(b"").hexdigest()
SAFE = "-_.~"


# ============================================================================
# S3 (SigV4, region auto, 只发无 body 的 GET)
# ============================================================================
def _request(path, query=None):
    """path: 未编码的 /桶/键; query: 参数表."""
    t = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    uri = quote(path, safe="/" + SAFE)
    qs = "&".join(
        f"{quote(k, safe=SAFE)}={quote(v, safe=SAFE)}"
        for k, v in sorted((query or {}).items())
    )
    headers = {"host": HOST, "x-amz-content-sha256": EMPTY_SHA, "x-amz-date": t}
    signed = ";".join(sorted(headers))
    canon = "\n".join(
        [
            "GET",
            uri,
            qs,
            *(f"{k}:{headers[k]}" for k in sorted(headers)),
            "",
            signed,
            EMPTY_SHA,
        ]
    )
    scope = f"{t[:8]}/auto/s3/aws4_request"
    to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", t, scope, hashlib.sha256(canon.encode()).hexdigest()]
    )
    key = ("AWS4" + SECRET_ACCESS_KEY).encode()
    for part in scope.split("/"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={ACCESS_KEY_ID}/{scope}, "
        f"SignedHeaders={signed}, Signature={sig}"
    )
    url = f"https://{HOST}{uri}" + (f"?{qs}" if qs else "")
    return urllib.request.urlopen(
        urllib.request.Request(url, headers=headers), timeout=60
    )


def _list():
    """云端 PREFIX 下全部对象 {相对路径: (字节, LastModified epoch)}; ListObjectsV2 每页 1000."""
    out, token = {}, None
    while True:
        q = {"list-type": "2", "prefix": PREFIX + "/"}
        if token:
            q["continuation-token"] = token
        with _request(f"/{BUCKET}", q) as r:
            root = ET.fromstring(r.read())
        for c in root.iter(NS + "Contents"):
            key = c.findtext(NS + "Key")
            rel = key[len(PREFIX) + 1 :]
            assert rel and not rel.startswith("/") and ".." not in rel.split("/"), key
            lm = c.findtext(NS + "LastModified").replace("Z", "+00:00")
            out[rel] = (
                int(c.findtext(NS + "Size")),
                datetime.fromisoformat(lm).timestamp(),
            )
        if root.findtext(NS + "IsTruncated") != "true":
            return out
        token = root.findtext(NS + "NextContinuationToken")


# ============================================================================
# 比对 / 下载
# ============================================================================
def _plan(remote):
    """(新增, 覆盖) 相对路径."""
    new, upd = [], []
    for rel, (n, ts) in remote.items():
        p = OUTPUT / rel
        if not p.exists():
            new.append(rel)
            continue
        st = p.stat()
        if st.st_size != n or int(st.st_mtime) != int(ts):
            upd.append(rel)
    return sorted(new), sorted(upd)


class _Progress:
    def __init__(self, files, total):
        self.files, self.total, self.nf, self.nb = files, total, 0, 0
        self.t0, self.lock = time.monotonic(), threading.Lock()

    def add(self, n=0, file=False):
        with self.lock:
            self.nb += n
            self.nf += file

    def show(self):
        v = self.nb / max(time.monotonic() - self.t0, 1e-9)
        eta = int((self.total - self.nb) / v) if v else 0
        print(
            f"\r\033[K  {self.nf}/{self.files} 个  {_size(self.nb)} / {_size(self.total)}"
            f"  {_size(v)}/s  ETA {eta // 60}m{eta % 60:02d}s",
            end="",
            flush=True,
        )


def _get(rel, size, ts, prog):
    dst = OUTPUT / rel
    tmp = dst.with_name(dst.name + ".tmp")
    dst.parent.mkdir(parents=True, exist_ok=True)
    with _request(f"/{BUCKET}/{PREFIX}/{rel}") as r, open(tmp, "wb") as f:
        while chunk := r.read(1 << 20):
            f.write(chunk)
            prog.add(len(chunk))
    assert tmp.stat().st_size == size, f"{rel}: 大小 {tmp.stat().st_size} ≠ 云端 {size}"
    os.utime(tmp, (ts, ts))
    os.replace(tmp, dst)
    prog.add(file=True)


def _size(n):
    for u in ("B", "KiB", "MiB", "GiB"):
        if abs(n) < 1024:
            return f"{n:.0f} {u}" if u == "B" else f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.2f} TiB"


# ============================================================================
# 主流程
# ============================================================================
def main():
    print(f"r2://{BUCKET}/{PREFIX} → {OUTPUT}\n")
    print("  列云端 ...", end="", flush=True)
    remote = _list()
    new, upd = _plan(remote)
    total = lambda ps: sum(remote[p][0] for p in ps)
    print(f"\r\033[K  云端 {len(remote)} 个 · {_size(total(remote))}")
    print(f"  新增 {len(new)} 个 · {_size(total(new))}")
    print(f"  覆盖 {len(upd)} 个 · {_size(total(upd))}  (与云端不符, 以云端为准)")
    for p in upd[:PREVIEW]:
        print(f"    ~ {p}")
    if len(upd) > PREVIEW:
        print(f"    ... 另 {len(upd) - PREVIEW} 个")
    todo = new + upd
    if not todo:
        print("\n已一致")
        return

    need, free = (
        total(todo),
        shutil.disk_usage(OUTPUT if OUTPUT.exists() else OUTPUT.parent).free,
    )
    assert need < free, f"磁盘不足: 需 {_size(need)}, 余 {_size(free)}"
    print()
    prog = _Progress(len(todo), need)
    with ThreadPoolExecutor(WORKERS) as ex:
        pending = {ex.submit(_get, p, *remote[p], prog) for p in todo}
        while pending:
            done, pending = wait(pending, timeout=0.5, return_when=FIRST_EXCEPTION)
            prog.show()
            for f in done:
                if f.exception():
                    ex.shutdown(cancel_futures=True)
                    raise f.exception()
    print("\n\n完成")


if __name__ == "__main__":
    main()
