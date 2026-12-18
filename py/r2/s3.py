"""R2 公共件 (push.py / pull.py 共用; 纯标准库): 凭据 / SigV4 / 分阶段列云端 / ETag / 单行状态

ETag  = 对象内容指纹, 两侧比对只认它: 字节 < CUTOFF 为整体 MD5; 否则 rclone 按 CHUNK 分片上传,
        为各片 MD5 拼接后再 MD5 + "-片数". 本地值按 (字节, mtime_ns, ctime_ns) 缓存于 CACHE, 只算变过的文件
"""

import hashlib
import hmac
import http.client
import json
import os
import socket
import ssl
import threading
import time
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

# ============================================================================
# CONFIG  (直接改这里)
# ============================================================================
# R2 令牌: push 需 Object Read & Write (仅限 BUCKET); pull 只需 Object Read
ENDPOINT = "https://2564a29a14f5af6be1c4fa3aa064175a.us.r2.cloudflarestorage.com"
ACCESS_KEY_ID = "f9ca88fe54ebda60fe3f7dff9682a839"
SECRET_ACCESS_KEY = "9dd4812308286e5228018da839961829af15b77899613a8aa66bfe1149ca4185"
BUCKET, PREFIX = "stk", "stk-output"
TIMEOUT = 60  # 单次 socket 操作 (连接 / 握手 / 收包) 超时秒数
CUTOFF, CHUNK = 200 << 20, 64 << 20  # rclone 分片口径 (push 经 FLAGS 锁定), ETag 据此计算
CACHE = Path.home() / ".cache" / "stk-r2-etag.json"  # 绝对路径 → [字节, mtime_ns, ctime_ns, ETag]
HASHERS = 8  # 并发算本地 ETag 的文件数

HOST = urlparse(ENDPOINT).netloc
NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"
EMPTY_SHA = hashlib.sha256(b"").hexdigest()
SAFE = "-_.~"


def size(n):
    for u in ("B", "KiB", "MiB", "GiB"):
        if abs(n) < 1024:
            return f"{n:.0f} {u}" if u == "B" else f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.2f} TiB"


# ============================================================================
# 单行状态
# ============================================================================
class Status:
    """后台每 0.2s 重绘 '  标签  阶段'; 阶段文本里的 {t} = 该阶段已耗时, 卡在哪一步一眼可见.
    done() 收尾为 '  结果  (总耗时)'; 异常退出则换行, 留住卡住时的那一行."""

    def __init__(self, label):
        self.label, self.text = label, ""
        self.t0 = self.t = time.monotonic()
        self.halt = threading.Event()
        self.th = threading.Thread(target=self._loop, daemon=True)

    def __enter__(self):
        self.th.start()
        return self

    def __exit__(self, kind, *_):
        self._stop()
        if kind:
            print()

    def set(self, text, restart=True):
        if restart:
            self.t = time.monotonic()
        self.text = text

    def done(self, text):
        self._stop()
        print(f"\r\033[K  {text}  ({time.monotonic() - self.t0:.1f}s)")

    def _stop(self):
        self.halt.set()
        self.th.join()

    def _loop(self):
        while not self.halt.wait(0.2):
            t = f"{time.monotonic() - self.t:.1f}s"
            print(f"\r\033[K  {self.label}  {self.text.format(t=t)}", end="", flush=True)


# ============================================================================
# S3 (SigV4, region auto, 只发无 body 的 GET)
# ============================================================================
def _sign(path, query):
    """(请求目标, 头); path: 未编码的 /桶/键; query: 参数表."""
    t = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    uri = quote(path, safe="/" + SAFE)
    qs = "&".join(
        f"{quote(k, safe=SAFE)}={quote(v, safe=SAFE)}" for k, v in sorted(query.items())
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
    return uri + (f"?{qs}" if qs else ""), headers


def get(key):
    """GET 对象 PREFIX/key (独立连接), 返回 urllib 响应."""
    target, headers = _sign(f"/{BUCKET}/{PREFIX}/{key}", {})
    req = urllib.request.Request(f"https://{HOST}{target}", headers=headers)
    return urllib.request.urlopen(req, timeout=TIMEOUT)


def list_objects():
    """云端 PREFIX 下全部对象 {相对路径: (字节, LastModified epoch, ETag)}.
    ListObjectsV2 每页 1000, 单连接复用; 状态行逐阶段: 连接 → TLS 握手 → 第 n 页 等响应 → 第 n 页 收包."""
    with Status("列云端") as st:
        st.set(f"连接 {HOST} {{t}}")
        sock = socket.create_connection((HOST, 443), timeout=TIMEOUT)
        st.set(f"TLS 握手 {sock.getpeername()[0]} {{t}}")
        conn = http.client.HTTPSConnection(HOST, timeout=TIMEOUT)
        conn.sock = ssl.create_default_context().wrap_socket(sock, server_hostname=HOST)
        out, token, page = {}, None, 0
        while True:
            page += 1
            q = {"list-type": "2", "prefix": PREFIX + "/"}
            if token:
                q["continuation-token"] = token
            head, tail = f"第 {page} 页", f"已列 {len(out)} 个"
            st.set(f"{head} · 等响应 {{t}} · {tail}")
            target, headers = _sign(f"/{BUCKET}", q)
            conn.request("GET", target, headers=headers)
            r = conn.getresponse()
            assert r.status == 200, f"LIST {r.status}: {r.read()[:300]!r}"
            buf, whole = bytearray(), f" / {size(r.length)}" if r.length else ""
            st.set(f"{head} · 收 0 B{whole} {{t}} · {tail}")
            while chunk := r.read1(1 << 16):
                buf += chunk
                st.set(f"{head} · 收 {size(len(buf))}{whole} {{t}} · {tail}", restart=False)
            root = ET.fromstring(bytes(buf))
            for c in root.iter(NS + "Contents"):
                key = c.findtext(NS + "Key")
                rel = key[len(PREFIX) + 1 :]
                assert rel and not rel.startswith("/") and ".." not in rel.split("/"), key
                n, tag = int(c.findtext(NS + "Size")), c.findtext(NS + "ETag").strip('"')
                assert ("-" in tag) == (n >= CUTOFF), f"{key}: ETag {tag} 与分片口径不符"
                lm = c.findtext(NS + "LastModified").replace("Z", "+00:00")
                out[rel] = (n, datetime.fromisoformat(lm).timestamp(), tag)
            if root.findtext(NS + "IsTruncated") != "true":
                break
            token = root.findtext(NS + "NextContinuationToken")
        conn.close()
        st.done(f"云端 {len(out)} 个 · {size(sum(v[0] for v in out.values()))} · {page} 页")
    return out


# ============================================================================
# ETag
# ============================================================================
class ETag:
    """增量计算, 口径见模块注释; size 定整体 / 分片."""

    def __init__(self, size):
        self.multi, self.left, self.parts = size >= CUTOFF, CHUNK, []
        self.md5 = hashlib.md5()

    def update(self, b):
        b = memoryview(b)
        while self.multi and len(b) >= self.left:
            self.md5.update(b[: self.left])
            b = b[self.left :]
            self.parts.append(self.md5.digest())
            self.md5, self.left = hashlib.md5(), CHUNK
        self.md5.update(b)
        self.left -= len(b)

    def hexdigest(self):
        if not self.multi:
            return self.md5.hexdigest()
        parts = self.parts + ([self.md5.digest()] if self.left < CHUNK else [])
        return f"{hashlib.md5(b''.join(parts)).hexdigest()}-{len(parts)}"


def _key(p):
    st = os.stat(p)
    return [st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def _load():
    return json.loads(CACHE.read_text()) if CACHE.exists() else {}


def _save(cache):
    """剔已不存在的文件后原子落盘."""
    CACHE.parent.mkdir(parents=True, exist_ok=True)
    tmp = CACHE.with_name(CACHE.name + ".tmp")
    tmp.write_text(json.dumps({k: v for k, v in cache.items() if os.path.exists(k)}))
    os.replace(tmp, CACHE)


def etags(paths):
    """{路径: 本地 ETag}; 缓存命中 (字节 / mtime / ctime 皆同) 直接取, 其余多线程读盘现算; 状态行显示校验进度."""
    cache, out, todo = _load(), {}, []
    for p in paths:
        k, c = _key(p), cache.get(str(p))
        if c and c[:3] == k:
            out[p] = c[3]
        else:
            todo.append((p, k))
    total, lock, got = sum(k[0] for _, k in todo), threading.Lock(), [0, 0]

    def tick(n=0, file=0):
        with lock:
            got[0] += file
            got[1] += n
            st.set(f"现算 {got[0]}/{len(todo)} 个 · {size(got[1])} / {size(total)} {{t}}", restart=False)

    def one(p, k):
        h = ETag(k[0])
        with open(p, "rb") as f:
            while b := f.read(1 << 20):
                h.update(b)
                tick(len(b))
        tick(file=1)
        cache[str(p)] = [*k, h.hexdigest()]
        return h.hexdigest()

    with Status("校验本地") as st:
        tick()
        with ThreadPoolExecutor(HASHERS) as ex:
            for (p, _), tag in zip(todo, ex.map(lambda a: one(*a), todo)):
                out[p] = tag
        _save(cache)
        st.done(f"ETag {len(out)} 个 · 缓存 {len(out) - len(todo)} · 现算 {len(todo)} ({size(total)})")
    return out


def remember(tags):
    """{路径: ETag} 按文件当前 (字节, mtime, ctime) 记入缓存; 用于刚落盘且已校验的文件."""
    cache = _load()
    cache.update({str(p): [*_key(p), tag] for p, tag in tags.items()})
    _save(cache)
