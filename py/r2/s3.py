"""R2 公共件 (push.py / pull.py 共用; 纯标准库): 凭据 / SigV4 / 分阶段列云端 / 单行状态"""

import hashlib
import hmac
import http.client
import socket
import ssl
import threading
import time
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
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
    """云端 PREFIX 下全部对象 {相对路径: (字节, LastModified epoch)}.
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
                lm = c.findtext(NS + "LastModified").replace("Z", "+00:00")
                out[rel] = (
                    int(c.findtext(NS + "Size")),
                    datetime.fromisoformat(lm).timestamp(),
                )
            if root.findtext(NS + "IsTruncated") != "true":
                break
            token = root.findtext(NS + "NextContinuationToken")
        conn.close()
        st.done(f"云端 {len(out)} 个 · {size(sum(n for n, _ in out.values()))} · {page} 页")
    return out
