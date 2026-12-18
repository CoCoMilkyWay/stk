"""巨潮资讯公告首次回补 (本地跑, 一次性): hisAnnouncement 全市场逐日 → output/data/fundamental/<yyyy>-<mm>/announcement.parquet.

落盘 = 日常 sync 的 Month 分片 (fundamental Store 同形; 增量由 SPECS 的 announcement 一行接管):
    一月一个 parquet, 单 row group, zstd 3, .tmp + rename (中断不留半文件).
    只拉已关月 (月末 < 今天 − LOOKBACK): 写盘日 ≥ 月末 + LOOKBACK ⇒ 落地即 Frozen; 开放月交给 sync.
    已有分片的月跳过 (= 断点续跑); 一月各日都拉齐才落盘, 中断只丢在途的月.
列 = 响应原样 (名不改), 去掉恒空的 (DROP_NULL / announcementContent) 与和别列相同的 (DROP_SAME), 逐行断言确是如此; 两处解码:
    secCode          → "<码>.<交易所>" (交易所 = pageColumn 前两位): 资产键列 (同 Bq instrument / Tu ts_code)
    announcementTime → timestamp[ns] 北京时间 (响应为 UTC 毫秒): vd, 按它归日 / 归月 (与 Bq 表的 timestamp 同口径)
    行序 = (announcementTime, secCode, announcementId).

远端口径 (实测):
    POST /new/hisAnnouncement/query, seDate = 一日 (column=szse 即沪深京全市场); 每页恒 30 条, 翻页序稳定;
    一次查询至多翻 100 页 (3000 条), 再往后不报错而是重复第 1 页 ⇒ 一日 ≤ 3000 条直接翻页, 超了按公司拆:
    stock = "码,orgId;…" (公司表 szse_stock.json 含退市, 按 orgId 去重: A / B 股共一个 orgId; 列表超 ~1000 字整个被忽略 ⇒ 一批 ≤ STOCK_CHARS 字),
    各批 ≤ 3000 条翻页. 一日的行按 (announcementId, secCode) 去重后须恰等于该日总数 (断言).
    单 IP 4 路并发 ~8 req/s 不封, 8 路 ~13 req/s 即 403 (不到 1 分钟解封).
出口: 直连 + 快代理私密代理 (凭据读 cpp/include/api/kdl/client.hpp), 每出口 CONNS 条连接共享 GAP 节拍;
    请求失败 (网络 / 非 200 / 非 JSON) 即判出口坏: 直连冷却 COOL 秒, 代理弃掉另提; 代理到期前 MARGIN 秒弃; 提不出 (余量用完) 即只剩直连.

配置见 CONFIG 区块, 直接改变量, 不走命令行.
"""

import base64
import calendar
import datetime as dt
import http.client
import json
import math
import os
import re
import threading
import time
import traceback
import urllib.parse
import urllib.request
from collections import deque
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

# ============================================================================
# CONFIG  (直接改这里)
# ============================================================================
PROXIES = 10  # 代理 IP 并发个数 (0 = 只直连)
CONNS = 4  # 每出口的连接数
GAP = 0.25  # 每出口相邻请求的最小间隔 [s]
COOL = 60  # 直连判坏后的冷却 [s]
MARGIN = 15  # 代理到期前这么久即弃 [s]
RETRY = 10  # 代理提取失败后隔这么久再提 [s]
TRIES = 30  # 一次请求至多换几次出口
START = (2015, 1)  # 同 fundamental::kSyncStart
LOOKBACK = 7  # 同 fundamental::kLookbackDays

# ============================================================================
# 落盘口径
# ============================================================================
NAME = "announcement"
ROOT = Path(__file__).resolve().parents[3]
FUND = ROOT / "output" / "data" / "fundamental"
KDL = ROOT / "cpp" / "include" / "api" / "kdl" / "client.hpp"

SCHEMA = pa.schema(
    [
        ("secCode", pa.string()),
        ("secName", pa.string()),
        ("orgId", pa.string()),
        ("announcementId", pa.string()),
        ("announcementTitle", pa.string()),
        ("announcementTime", pa.timestamp("ns")),
        ("adjunctUrl", pa.string()),
        ("adjunctSize", pa.int64()),
        ("adjunctType", pa.string()),
        ("columnId", pa.string()),
        ("pageColumn", pa.string()),
        ("announcementType", pa.string()),
        ("associateAnnouncement", pa.string()),
    ]
)
DROP_NULL = ("id", "storageTime", "important", "batchNum", "orgName", "announcementTypeName", "secNameList")
DROP_SAME = {"tileSecName": "secName", "shortTitle": "announcementTitle"}
FIELDS = set(SCHEMA.names) | set(DROP_NULL) | set(DROP_SAME) | {"announcementContent"}
EXCHS = ("SZ", "SH", "BJ")
BEIJING = 8 * 3600 * 1000  # [ms]

# ============================================================================
# 远端口径
# ============================================================================
HOST = "www.cninfo.com.cn"
QUERY = "/new/hisAnnouncement/query"
STOCKS = "/new/data/szse_stock.json"
PAGE, DEPTH = 30, 100  # 每页条数 / 一次查询至多翻的页
STOCK_CHARS = 900  # 一批公司的 stock 参数至多几字
HDR = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
    "X-Requested-With": "XMLHttpRequest",
    "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
    "Referer": f"http://{HOST}/new/commonUrl/pageOfSearch?url=disclosure/list/search",
    "Connection": "keep-alive",
}


def form(day, page, stock=""):
    return dict(pageNum=page, pageSize=PAGE, column="szse", tabName="fulltext", plate="", stock=stock, searchkey="", secid="",
                category="", trade="", seDate=f"{day}~{day}", sortName="", sortType="", isHLtitle="true")


def kdl():
    """快代理凭据 (SecretId, SecretKey, User, Pass): 与 C++ 侧同一份常量"""
    src = KDL.read_text()
    return tuple(re.search(rf'{k} = "([^"]+)"', src).group(1) for k in ("kSecretId", "kSecretKey", "kUser", "kPass"))


# ============================================================================
# 出口: 直连 / 一个代理 IP; 每出口至多 CONNS 条连接租用, 共享 GAP 节拍
# ============================================================================
class Exit:
    def __init__(self, proxy=None, expire=math.inf):
        self.proxy, self.expire = proxy, expire  # proxy = (host, port) | None = 直连
        self.leases, self.hold, self.dead = 0, 0.0, False
        self.next, self.lock = 0.0, threading.Lock()

    def up(self, now):
        return not self.dead and now >= self.hold and now < self.expire - MARGIN

    def pace(self):
        with self.lock:
            now = time.monotonic()
            t = max(now, self.next)
            self.next = t + GAP
        time.sleep(t - now)


class Pool:
    def __init__(self):
        self.id, self.key, user, pw = kdl()
        self.auth = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
        self.cv = threading.Condition()
        self.direct, self.proxies = Exit(), []
        self.dry, self.wait_until = PROXIES == 0, 0.0  # 提不出了 (此后只直连) / 提取失败后的冷却
        self.used, self.left, self.why = 0, -1, ""
        self.sent = self.ok = 0

    def lease(self):
        with self.cv:
            while True:
                now = time.monotonic()
                self.proxies = [e for e in self.proxies if e.up(now) or e.leases]
                for e in (self.direct, *self.proxies):
                    if e.up(now) and e.leases < CONNS:
                        e.leases += 1
                        return e
                if not self.dry and now >= self.wait_until and sum(e.up(now) for e in self.proxies) < PROXIES:
                    e = self.extract()
                    if e:
                        e.leases += 1
                        self.proxies.append(e)
                        return e
                self.cv.wait(1.0)

    def count(self, ok):
        with self.cv:
            self.sent += 1
            self.ok += ok

    def release(self, e, ok):
        with self.cv:
            e.leases -= 1
            if not ok and e.proxy:
                e.dead = True
            elif not ok:
                e.hold = time.monotonic() + COOL
            self.cv.notify_all()

    def extract(self):
        """提一个代理 IP (持 cv 调用); 失败 → None (余量用完等 code ≠ 0 → 此后不再提)"""
        url = f"https://dps.kdlapi.com/api/getdps/?secret_id={self.id}&signature={self.key}&num=1&format=json&f_et=1"
        try:
            j = json.load(urllib.request.urlopen(url, timeout=10))
        except (OSError, ValueError) as e:
            self.why, self.wait_until = repr(e), time.monotonic() + RETRY
            return None
        if j["code"] != 0:
            self.why, self.dry = f"getdps code {j['code']}: {j.get('msg')}", True
            print(f"\n[kdl] {self.why} → 此后只直连", flush=True)
            return None
        d = j["data"]
        addr, secs = d["proxy_list"][0].split(",")
        host, port = addr.split(":")
        self.used += 1
        self.left = d.get("order_left_count", d.get("today_left_count", -1))
        return Exit((host, int(port)), time.monotonic() + int(secs))


class Link:
    """一个工作线程的连接: 租一个出口, 出口坏了 / 到期即换"""

    def __init__(self, pool):
        self.pool, self.e, self.c = pool, None, None

    def post(self, f):
        body = urllib.parse.urlencode(f)
        for _ in range(TRIES):
            if self.e and not self.e.up(time.monotonic()):
                self.drop(True)
            if not self.e:
                self.e = self.pool.lease()
                self.c = http.client.HTTPConnection(*(self.e.proxy or (HOST, 80)), timeout=20)
            self.e.pace()
            hdr = HDR | {"Proxy-Authorization": self.pool.auth} if self.e.proxy else HDR
            try:
                self.c.request("POST", f"http://{HOST}{QUERY}" if self.e.proxy else QUERY, body, hdr)
                r = self.c.getresponse()
                raw = r.read()
                if r.status == 200 and "totalAnnouncement" in (j := json.loads(raw)):
                    self.pool.count(True)
                    return j
            except (OSError, http.client.HTTPException, ValueError):
                pass
            self.pool.count(False)
            self.drop(False)
        assert False, f"请求 {TRIES} 次都没成: {f}"

    def drop(self, ok):
        self.c.close()
        self.pool.release(self.e, ok)
        self.e = self.c = None


# ============================================================================
# 一日: 全市场 ≤ 3000 条直接翻页, 否则按公司批翻页; 去重后须等于总数
# ============================================================================
def pages(link, day, stock, first):
    n = first["totalAnnouncement"]
    assert n <= PAGE * DEPTH, f"{day}: 一次查询 {n} 条, 超翻页上限 (stock={stock[:60]}…)"
    rows = list(first["announcements"] or [])
    for p in range(2, math.ceil(n / PAGE) + 1):
        rows += link.post(form(day, p, stock))["announcements"] or []
    return rows


def day_rows(link, day, batches):
    for _ in range(3):
        first = link.post(form(day, 1))
        n = first["totalAnnouncement"]
        if n <= PAGE * DEPTH:
            rows = pages(link, day, "", first)
        else:
            rows = []
            for b in batches:
                rows += pages(link, day, b, link.post(form(day, 1, b)))
        uniq = {(r["announcementId"], r["secCode"]): r for r in rows}
        if len(uniq) == n:
            return [convert(r, day) for r in uniq.values()]
        print(f"\n[{day}] 去重后 {len(uniq)} 条 ≠ 总数 {n}, 重拉", flush=True)
    assert False, f"{day}: 三次都对不上总数"


def convert(r, day):
    assert set(r) == FIELDS, f"响应字段变了: {set(r) ^ FIELDS}"
    for k in DROP_NULL:
        assert r[k] is None, (k, r)
    assert r["announcementContent"] in (None, ""), r
    for k, same in DROP_SAME.items():
        assert r[k] == r[same], (k, r)
    code, ex = r["secCode"], (r["pageColumn"] or "")[:2]
    assert re.fullmatch(r"\d{6}", code) and ex in EXCHS, r
    ms = r["announcementTime"] + BEIJING
    assert dt.datetime.fromtimestamp(ms / 1000, dt.UTC).strftime("%Y-%m-%d") == day, r
    s = lambda k: None if r[k] is None else str(r[k])
    return {
        "secCode": f"{code}.{ex}",
        "secName": s("secName"),
        "orgId": s("orgId"),
        "announcementId": s("announcementId"),
        "announcementTitle": s("announcementTitle"),
        "announcementTime": ms * 1_000_000,
        "adjunctUrl": s("adjunctUrl"),
        "adjunctSize": None if r["adjunctSize"] is None else int(r["adjunctSize"]),
        "adjunctType": s("adjunctType"),
        "columnId": s("columnId"),
        "pageColumn": s("pageColumn"),
        "announcementType": s("announcementType"),
        "associateAnnouncement": s("associateAnnouncement"),
    }


# ============================================================================
# 月: 分片路径 / 落盘
# ============================================================================
def shard(ym):
    return FUND / f"{ym[0]:04d}-{ym[1]:02d}" / f"{NAME}.parquet"


def save(ym, rows):
    rows.sort(key=lambda r: (r["announcementTime"], r["secCode"], r["announcementId"]))
    t = pa.Table.from_pylist(rows, SCHEMA)
    p = shard(ym)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".tmp")
    pq.write_table(t, tmp, compression="zstd", compression_level=3, row_group_size=max(t.num_rows, 1))
    os.replace(tmp, p)
    return t.num_rows, p.stat().st_size


def closed_months(today):
    out, (y, m) = [], START
    while True:
        last = dt.date(y, m, calendar.monthrange(y, m)[1])
        if last >= today - dt.timedelta(days=LOOKBACK):
            return out
        out.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def stock_batches():
    req = urllib.request.Request(f"http://{HOST}{STOCKS}", headers={"User-Agent": HDR["User-Agent"]})
    seen, out, cur = set(), [], ""
    for x in json.load(urllib.request.urlopen(req, timeout=30))["stockList"]:
        if x["orgId"] in seen:
            continue
        seen.add(x["orgId"])
        item = f"{x['code']},{x['orgId']}"
        if cur and len(cur) + 1 + len(item) > STOCK_CHARS:
            out.append(cur)
            cur = ""
        cur = f"{cur};{item}" if cur else item
    out.append(cur)
    return out, len(seen)


# ============================================================================
# 主流程
# ============================================================================
def main():
    assert FUND.is_dir(), f"{FUND} 缺失"
    months = [ym for ym in closed_months(dt.date.today()) if not shard(ym).exists()]
    days = deque(f"{y:04d}-{m:02d}-{d:02d}" for y, m in months for d in range(1, calendar.monthrange(y, m)[1] + 1))
    total_days = len(days)
    print(f"巨潮公告回补 → {FUND}/<yyyy>-<mm>/{NAME}.parquet  待拉 {len(months)} 个月 / {total_days} 日"
          f"  (出口: 直连 + 代理 {PROXIES} 个, 每出口 {CONNS} 连接, 节拍 {GAP}s)")
    if not months:
        return
    batches, n_org = stock_batches()
    print(f"公司表 {n_org} 家 → {len(batches)} 批 (一日超 {PAGE * DEPTH} 条时按批拉)")

    pool, lock = Pool(), threading.Lock()
    left = {ym: calendar.monthrange(*ym)[1] for ym in months}
    got = {ym: [] for ym in months}
    done = {"days": 0, "months": 0, "rows": 0}
    t0 = time.monotonic()

    def work():
        try:
            link = Link(pool)
            while True:
                with lock:
                    if not days:
                        return
                    day = days.popleft()
                rows = day_rows(link, day, batches)
                ym = (int(day[:4]), int(day[5:7]))
                with lock:
                    got[ym] += rows
                    left[ym] -= 1
                    done["days"] += 1
                    full = got.pop(ym) if left[ym] == 0 else None
                if full is not None:
                    n, size = save(ym, full)
                    with lock:
                        done["months"] += 1
                        done["rows"] += n
                    print(f"\r\033[K  {ym[0]:04d}-{ym[1]:02d}  {n:>7} 行  {size / 2**20:6.1f} MB", flush=True)
        except BaseException:
            traceback.print_exc()
            os._exit(1)

    def show():
        while True:
            time.sleep(2)
            el = time.monotonic() - t0
            with pool.cv:
                now = time.monotonic()
                n_px = sum(e.up(now) for e in pool.proxies)
                direct = "直连" if pool.direct.up(now) else "直连冷却"
                st = f"请求 {pool.sent} (失败 {pool.sent - pool.ok}) {pool.sent / el:.1f}/s · {direct} + 代理 {n_px} · 已提 IP {pool.used} (余 {pool.left})"
            print(f"\r\033[K月 {done['months']}/{len(months)} · 日 {done['days']}/{total_days} · {st} · {el / 60:.0f} 分", end="", flush=True)

    threading.Thread(target=show, daemon=True).start()
    ts = [threading.Thread(target=work, daemon=True) for _ in range((1 + PROXIES) * CONNS)]
    for t in ts:
        t.start()
    try:
        while any(t.is_alive() for t in ts):
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n中断: 已落盘的月保留, 重跑即续", flush=True)
        os._exit(130)
    print(f"\n完成: {done['months']} 个月 {done['rows']} 行, 请求 {pool.sent} 次, 用 IP {pool.used} 个, {(time.monotonic() - t0) / 60:.0f} 分钟")


if __name__ == "__main__":
    main()
