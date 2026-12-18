"""巨潮资讯公告首次回补 (本地跑, 一次性): hisAnnouncement 全市场逐日 → data/fundamental/<yyyy>-<mm>/announcement.parquet (本脚本同目录).

增量 = C++ sync 的巨潮轨 (SPECS announcement 一行 / cpp/include/api/cninfo/client.hpp): 拆分 / 核对 / 列口径与本脚本同一套, 落盘逐列同形.
落盘 = 日常 sync 的 Month 分片 (fundamental Store 同形), 先落暂存区 data/ (.gitignore 里; run.py 只问删未忽略的):
    data/fundamental/<yyyy>-<mm>/announcement.parquet, 一月一个, 单 row group, zstd 3.
    SPECS 有了 announcement 一行之后 INSTALL = True 再跑一次: 逐分片 rename 进 output/data/fundamental, 增量由 sync 接管;
    在那之前不进 output/: 不在 SPECS 的表名开机整理会逐组问删.
    只拉已关月 (月末 < 今天 − LOOKBACK): 写盘日 ≥ 月末 + LOOKBACK ⇒ 搬进去即 Frozen; 开放月交给 sync.
一张表 = 巨潮两栏 (TABS): fulltext 公告全文 ∪ relation 投资者关系 (调研记录等); 同一接口同一字段, 编号不相交 (逐日断言),
    栏由 announcementType 自明 (relation 每段都是 0120xx, 全文一段都不是; 逐行断言), 上层不必知道有两栏.
一行 = 一篇公告 (announcementId 唯一). 列 = 响应原样 (名不改, 值不改), 去掉恒空的 (DROP_NULL / announcementContent) 与由别列推出的 (DROP_SAME:
    shortTitle = 空 / 标题 / 标题去掉尾部标点 TRAIL), 逐行断言确是如此;
    tileSecName 原样, 空取 secName (空与等于简称不分): 多为简称, 也可带标签 ("[券商公告]生物谷" = 券商代发的);
    secCode 原样: 可为多码 ("002500,112197,112218" = 股票 + 债券), 也可只挂债券码 (公司债公告挂 136206 而非 600352), 也可为空
    (退市公司的发行人公告: 武钢股份并入后 "14武钢债" 的公告, secCode 空、orgId "-") ⇒ 对到公司 / 股票走 orgId, 不走 secCode;
    唯一解码 announcementTime → timestamp[ns] 北京时间 (响应为 UTC 毫秒): vd, 按它归日 / 归月 (与 Bq 表的 timestamp 同口径).
    行序 = (announcementTime, announcementId).

完整与原子:
    分片在 = 该月完整: 一月各日两栏都拉齐 (每栏去重后恰等于该栏当日总数) 才写; 写 .tmp → fsync → 读回核对 (schema / 行数 / vd 统计) → rename → fsync 目录.
    任何断言 / 异常 / Ctrl-C / kill 都只丢在途的月, 已落的分片不动; 重跑跳过已有分片的月 (起手核对其 schema, 清掉本表的 .tmp 残留).
    单实例 (data/cninfo.lock).
    每页的响应先核对 (总数与第 1 页同 / 条数恰为该页应有 / 行的日 = 所查日 / 按公司拉时行的 orgId 在该批内) 再收:
    网络 / 非 200 / 非 JSON = 出口坏 (换出口重发); 内容不符 = 同一请求重发, 连续 CHECKS 次仍不符即断言 (远端口径变了, 不换出口烧 IP).

远端口径 (实测):
    POST /new/hisAnnouncement/query, seDate = 一日 (column=szse 即沪深京全市场); 每页恒 30 条, 翻页序稳定; 总数按篇计 (announcementId).
    一次查询至多翻 100 页 (CAP = 3000 条), 再往后不报错而是重复第 1 页 ⇒ 拆到每次 ≤ CAP:
      一栏一日 ≤ CAP → 直接翻页; 否则按板块 (PLATES 互斥, 之和 = 全市场, 断言) → 板块 ≤ CAP 直接翻页;
      否则按代码升序 / 降序各取前 CAP 条 (sortName=code, 序单调稳定): 两端之间无行即齐 (板块 ≤ 2·CAP);
      仍有中段 → 中段代码的公司分批补 (stock = "码,orgId;…", 公司表 szse_stock.json 按 orgId 去重; 列表超 ~1000 字整个被忽略 ⇒ 一批 ≤ STOCK_CHARS 字).
      公司表缺的 (纯 B 股 / 撤销的 B 股代码, 公司债码) 代码都在两端, 由升 / 降序取到; 每板块去重后须恰等于板块总数 (断言).
    单 IP 4 路并发 ~8 req/s 不封, 8 路 ~13 req/s 即 403 (不到 1 分钟解封).
出口: 直连 + 快代理私密代理 (Kdl ⇄ C++ kdl::Client, 凭据读 cpp/include/api/kdl/client.hpp), 每出口 CONNS 条连接共享 GAP 节拍;
    出口坏: 直连冷却 COOL 秒, 代理弃掉另提; 代理到期前 MARGIN 秒弃; 提取失败隔 RETRY 再提 (余量用完即只剩直连).
    出口池 (Pool ⇄ C++ IpPool): 在用的代理 IP 与余量落 data/cninfo_ips.json, 重启读回、经快代理核对剩余时长后接着用; 余量起手即查 (不耗 IP).

配置见 CONFIG 区块, 直接改变量, 不走命令行.
"""

import base64
import calendar
import datetime as dt
import fcntl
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
PROXIES = 20  # 代理 IP 并发个数 (0 = 只直连)
CONNS = 4  # 每出口的连接数
GAP = 0.25  # 每出口相邻请求的最小间隔 [s]
COOL = 60  # 直连判坏后的冷却 [s]
MARGIN = 15  # 代理到期前这么久即弃 [s]
RETRY = 10  # 代理提取失败后隔这么久再提 [s]
TRIES = 30  # 一次请求至多换几次出口
CHECKS = 3  # 一次请求的内容连续不符几次即断言
START = (2015, 1)  # 同 fundamental::kSyncStart
LOOKBACK = 7  # 同 fundamental::kLookbackDays
# True = 只搬迁不拉: 已关月须全齐且 SPECS 已有 announcement 一行; 各分片核对后 rename 进 output/data/fundamental (同一文件系统: 原子, mtime 不变)
INSTALL = False

# ============================================================================
# 落盘口径
# ============================================================================
NAME = "announcement"
HERE = Path(__file__).resolve().parent
DATA = HERE / "data"
STAGE = DATA / "fundamental"
IPS = DATA / "cninfo_ips.json"  # 出口池的盘上件 (见 Pool)
LOCK = DATA / "cninfo.lock"  # 单实例锁件 (见 hold)
ROOT = HERE.parent
FUND = ROOT / "output" / "data" / "fundamental"
KDL = ROOT / "cpp" / "include" / "api" / "kdl" / "client.hpp"

SCHEMA = pa.schema(
    [
        ("secCode", pa.string()),
        ("secName", pa.string()),
        ("tileSecName", pa.string()),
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
VD = "announcementTime"
DROP_NULL = (
    "id",
    "storageTime",
    "important",
    "batchNum",
    "orgName",
    "announcementTypeName",
    "secNameList",
)
DROP_SAME = {"shortTitle": "announcementTitle"}  # 空 / 同列 / 同列去掉尾部 TRAIL 字符 ("…法律意见书致：" → "…法律意见书致")
TRAIL = " :：,，.。;；、!！?？"
OR = {"tileSecName": "secName"}  # 空即取右列
FIELDS = set(SCHEMA.names) | set(DROP_NULL) | set(DROP_SAME) | {"announcementContent"}
assert set(OR) <= set(SCHEMA.names) and set(OR.values()) <= set(SCHEMA.names)
BEIJING = 8 * 3600 * 1000  # [ms]

# ============================================================================
# 远端口径
# ============================================================================
HOST = "www.cninfo.com.cn"
QUERY = "/new/hisAnnouncement/query"
STOCKS = "/new/data/szse_stock.json"
TABS = ("fulltext", "relation")  # 公告全文 / 投资者关系
RELATION = "0120"  # 投资者关系栏的类型码段前缀 (012001 调研记录 / 012003 / 012004 …)
PLATES = (
    "szmb",
    "szcy",
    "shmb",
    "shkcp",
    "bj",
)  # 深主板 (含中小板与深 B) / 创业板 / 沪主板 (含沪 B) / 科创板 / 北交所: 互斥, 之和 = 全市场
PAGE, CAP = 30, 3000  # 每页条数 / 一次查询至多取到的条数 (100 页)
STOCK_CHARS = 900  # 一批公司的 stock 参数至多几字
HDR = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
    "X-Requested-With": "XMLHttpRequest",
    "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
    "Referer": f"http://{HOST}/new/commonUrl/pageOfSearch?url=disclosure/list/search",
    "Connection": "keep-alive",
}


def form(day, page, tab, plate="", stock="", sort=""):
    """一次查询的表单; sort = "" (默认序) / "asc" / "desc" (按代码)"""
    return dict(
        pageNum=page,
        pageSize=PAGE,
        column="szse",
        tabName=tab,
        plate=plate,
        stock=stock,
        searchkey="",
        secid="",
        category="",
        trade="",
        seDate=f"{day}~{day}",
        sortName="code" if sort else "",
        sortType=sort,
        isHLtitle="true",
    )


def kdl():
    """快代理凭据 (SecretId, SecretKey, User, Pass): 与 C++ 侧同一份常量"""
    src = KDL.read_text()
    return tuple(
        re.search(rf'{k} = "([^"]+)"', src).group(1)
        for k in ("kSecretId", "kSecretKey", "kUser", "kPass")
    )


def day_of(ms):
    """响应的 announcementTime (UTC 毫秒) → 北京时间的日 'YYYY-MM-DD'"""
    return dt.datetime.fromtimestamp((ms + BEIJING) / 1000, dt.UTC).strftime("%Y-%m-%d")


# ============================================================================
# 出口: 直连 / 一个代理 IP; 每出口至多 CONNS 条连接租用, 共享 GAP 节拍
# ============================================================================
class Kdl:
    """快代理私密代理 API — 与 C++ kdl::Client 对仗: 提取 extract ⇄ 不耗 IP 的查询 left / secs; 一次一试不重试, 失败 → None, 原因记进 why"""

    HOST = "dps.kdlapi.com"

    def __init__(self):
        self.id, self.key, user, pw = kdl()
        self.auth = (
            "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
        )  # 经代理的请求带的 Proxy-Authorization
        self.why = ""

    def call(self, api, args=""):
        """GET https://HOST/api/<api>/?secret_id&signature<args>; 回包 {"code": 0, "data": …} → data, code ≠ 0 = 失败 (msg 是原因)"""
        try:
            j = json.load(
                urllib.request.urlopen(
                    f"https://{self.HOST}/api/{api}/?secret_id={self.id}&signature={self.key}{args}",
                    timeout=10,
                )
            )
        except (OSError, ValueError) as e:
            self.why = f"{api}: {e!r}"
            return None
        assert (
            isinstance(j, dict) and "code" in j
        ), f"kdl: {api} 回包不是 {{code, …}}: {j}"
        if j["code"] != 0:
            self.why = f"{api} code {j['code']}: {j.get('msg')}"
            return None
        return j["data"]

    def extract(self):
        """getdps: 提一个 → (出口 "ip:port", 自提取起可用 [s], 余量 [个] (-1 = 该型订单不报), 余量是今日的 (包月集中提取; 否 = 整张订单的, 按IP付费))"""
        d = self.call("getdps", "&num=1&format=json&f_et=1")
        if d is None:
            return None
        assert len(d["proxy_list"]) == 1, f"kdl: getdps 提一个却回了 {d['proxy_list']}"
        addr, secs = d["proxy_list"][0].split(",")
        assert int(secs) > 0, d
        daily = "order_left_count" not in d and "today_left_count" in d
        return (
            addr,
            int(secs),
            d.get("today_left_count" if daily else "order_left_count", -1),
            daily,
        )

    def left(self):
        """getipbalance: 余量 [个] (口径同 extract 的余量: 订单 / 今日), 不耗 IP"""
        d = self.call("getipbalance")
        if d is None:
            return None
        assert d["balance"] >= 0, d
        return d["balance"]

    def secs(self, addrs):
        """getdpsvalidtime: {"ip:port": 还可用 [s]} (不认识 / 已过期 = 0), 不耗 IP"""
        assert addrs
        d = self.call("getdpsvalidtime", "&proxy=" + ",".join(addrs))
        if d is None:
            return None
        assert all(d[a] >= 0 for a in addrs), d
        return {a: d[a] for a in addrs}


class Exit:
    """直连 (addr = None) / 一个代理 IP ("ip:port"); 时刻一律墙钟 (到期要落盘, 重启接着用)"""

    def __init__(self, addr=None, expire=math.inf):
        self.addr, self.expire = addr, expire
        self.proxy = (
            None
            if addr is None
            else (addr.rsplit(":", 1)[0], int(addr.rsplit(":", 1)[1]))
        )
        self.leases, self.hold, self.dead = 0, 0.0, False
        self.next, self.lock = 0.0, threading.Lock()

    def up(self, now):
        return not self.dead and now >= self.hold and now < self.expire - MARGIN

    def pace(self):
        with self.lock:
            now = time.time()
            t = max(now, self.next)
            self.next = t + GAP
        time.sleep(t - now)


class Pool:
    """出口池 — 与 C++ IpPool 对仗: 在用的代理 IP / 余量及其口径落盘 IPS (每变即整份原子重写); 起手读回, 向快代理核对剩余时长 (以它为准) 再接着用, 重启不另耗 IP;
    余量起手即查 (不耗 IP); 提取失败隔 RETRY 再提 (余量用完时只剩直连在跑)"""

    def __init__(self):
        self.kdl = Kdl()
        self.cv = threading.Condition()
        self.direct, self.proxies = Exit(), []
        self.wait_until = 0.0  # 提取失败后此前不提
        self.used, self.left, self.daily = 0, -1, False
        self.sent = self.ok = 0
        if IPS.exists():
            f = json.loads(IPS.read_text())
            self.left, self.daily = f["left"], f["daily"]
            if f["ips"] and (s := self.kdl.secs(list(f["ips"]))) is not None:
                now = time.time()
                live = sorted((a for a in s if s[a] > MARGIN), key=lambda a: -s[a])[
                    :PROXIES
                ]
                self.proxies = [Exit(a, now + s[a]) for a in live]
        if (n := self.kdl.left()) is not None:
            self.left = n
        with self.cv:
            self.save()

    def save(self):
        """整份原子重写 IPS (持 cv 调用): 在用的代理 IP (未判坏 ∧ 未到期) 的到期时刻 + 余量及其口径"""
        now = time.time()
        f = {
            "ips": {e.addr: e.expire for e in self.proxies if e.up(now)},
            "left": self.left,
            "daily": self.daily,
        }
        tmp = IPS.with_name(IPS.name + ".tmp")
        tmp.write_text(json.dumps(f, indent=2) + "\n")
        os.replace(tmp, IPS)

    def lease(self):
        with self.cv:
            while True:
                now = time.time()
                n = len(self.proxies)
                self.proxies = [e for e in self.proxies if e.up(now) or e.leases]
                if len(self.proxies) != n:
                    self.save()
                for e in (self.direct, *self.proxies):
                    if e.up(now) and e.leases < CONNS:
                        e.leases += 1
                        return e
                if (
                    now >= self.wait_until
                    and sum(e.up(now) for e in self.proxies) < PROXIES
                ):
                    e = self.extract()
                    if e:
                        e.leases += 1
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
                self.save()
            elif not ok:
                e.hold = time.time() + COOL
            self.cv.notify_all()

    def extract(self):
        """提一个代理 IP 入池 (持 cv 调用); 失败 → None, 隔 RETRY 再提"""
        g = self.kdl.extract()
        if g is None:
            self.wait_until = time.time() + RETRY
            return None
        addr, secs, self.left, self.daily = g
        self.used += 1
        e = Exit(addr, time.time() + secs)
        self.proxies.append(e)
        self.save()
        return e


class Link:
    """一个工作线程的连接: 租一个出口, 出口坏了 / 到期即换"""

    def __init__(self, pool):
        self.pool, self.e, self.c = pool, None, None

    def post(self, f, check):
        """发 f 直到回包 j 过 check(j): 传输失败换出口 (至多 TRIES 次), 内容不符同出口重发 (至多 CHECKS 次)"""
        body, bad = urllib.parse.urlencode(f), 0
        for _ in range(TRIES):
            if self.e and not self.e.up(time.time()):
                self.drop(True)
            if not self.e:
                self.e = self.pool.lease()
                self.c = http.client.HTTPConnection(
                    *(self.e.proxy or (HOST, 80)), timeout=20
                )
            self.e.pace()
            hdr = (
                HDR | {"Proxy-Authorization": self.pool.kdl.auth}
                if self.e.proxy
                else HDR
            )
            try:
                self.c.request(
                    "POST",
                    f"http://{HOST}{QUERY}" if self.e.proxy else QUERY,
                    body,
                    hdr,
                )
                r = self.c.getresponse()
                raw = r.read()
                j = json.loads(raw) if r.status == 200 else None
            except (OSError, http.client.HTTPException, ValueError):
                j = None
            if not isinstance(j, dict) or not isinstance(
                j.get("totalAnnouncement"), int
            ):
                self.pool.count(False)
                self.drop(False)
                continue
            self.pool.count(True)
            if check(j):
                return j
            bad += 1
            assert bad < CHECKS, f"回包内容连续 {CHECKS} 次不符: {f}"
        assert False, f"请求 {TRIES} 次都没成: {f}"

    def drop(self, ok):
        self.c.close()
        self.pool.release(self.e, ok)
        self.e = self.c = None


# ============================================================================
# 一日: 每栏 ≤ CAP 直接翻页, 否则按板块 → 代码两端 → 中段公司批; 每级去重后须等于总数
# ============================================================================
def fits(j, n, p, day, orgs):
    """第 p 页的回包: 总数 = n, 条数恰为该页应有 (n > CAP 时前 100 页都满 30), 行的日 = day, 行的 orgId 在 orgs 内 (None = 不限)"""
    want = PAGE if n > CAP else min(PAGE, n - (p - 1) * PAGE)
    a = j["announcements"] or []
    return (
        j["totalAnnouncement"] == n
        and len(a) == want
        and all(
            isinstance(r.get(VD), int)
            and day_of(r[VD]) == day
            and (orgs is None or r.get("orgId") in orgs)
            for r in a
        )
    )


def scan(link, day, tab, plate="", stock="", sort="", orgs=None):
    """一次查询 → (前 min(总数, CAP) 条, 总数); 总数 > CAP 且默认序 → (None, 总数) (再翻也只是重复第 1 页)"""
    f = lambda p: form(day, p, tab, plate, stock, sort)
    first = link.post(f(1), lambda j: fits(j, j["totalAnnouncement"], 1, day, orgs))
    n = first["totalAnnouncement"]
    if n > CAP and not sort:
        return None, n
    rows = list(first["announcements"] or [])
    for p in range(2, math.ceil(min(n, CAP) / PAGE) + 1):
        rows += link.post(f(p), lambda j, p=p: fits(j, n, p, day, orgs))[
            "announcements"
        ]
    return rows, n


def merge(rows):
    """按篇去重 → {announcementId: 行}; 同一篇在不同查询里 secCode 可能一短一长 (只股票码 ⇄ 股票 + 债券码):
    留码多的那份 (须为另一份的超集), 其余字段须相同"""
    out = {}
    for r in rows:
        k = r["announcementId"]
        if k not in out or out[k] == r:
            out[k] = r
            continue
        a, b = (set(codes(x)) for x in (out[k], r))
        rest = lambda x: {f: v for f, v in x.items() if f != "secCode"}
        assert rest(out[k]) == rest(r) and (
            a <= b or b <= a
        ), f"同一篇两样: {out[k]} ⇄ {r}"
        if b > a:
            out[k] = r
    return out


def codes(r):
    """行挂的各代码 (secCode 空 / null → [""])"""
    return (r["secCode"] or "").split(",")


def lead(r):
    """行的首个代码 (sortName=code 的排序键; 空排最前)"""
    return codes(r)[0]


def plate_rows(link, day, tab, plate, firms):
    """一栏一日一板块的全部行 + 板块总数"""
    rows, m = scan(link, day, tab, plate)
    if rows is None:
        lo, _ = scan(link, day, tab, plate, sort="asc")
        hi, _ = scan(link, day, tab, plate, sort="desc")
        rows = lo + hi
        if m > 2 * CAP:
            a, b = lead(lo[-1]), lead(hi[-1])
            for stock, orgs in batches([f for f in firms if a <= f[0] <= b]):
                part, k = scan(link, day, tab, plate, stock, orgs=orgs)
                assert (
                    part is not None
                ), f"{day} {tab} {plate}: 一批公司 {k} 条, 超 {CAP} (调小 STOCK_CHARS)"
                rows += part
    got = len(merge(rows))
    assert got == m, f"{day} {tab} {plate}: 去重后 {got} 篇 ≠ 板块总数 {m}"
    return rows, m


def tab_rows(link, day, tab, firms):
    """一栏一日的全部行 (按篇去重); 每级拆分去重后须等于总数"""
    rows, n = scan(link, day, tab)
    if rows is None:
        rows, total = [], 0
        for plate in PLATES:
            part, m = plate_rows(link, day, tab, plate, firms)
            rows += part
            total += m
        assert (
            total == n
        ), f"{day} {tab}: 各板块之和 {total} ≠ 全市场 {n} (PLATES 不全?)"
    uniq = merge(rows)
    assert len(uniq) == n, f"{day} {tab}: 去重后 {len(uniq)} 篇 ≠ 该日总数 {n}"
    return list(uniq.values())


def day_rows(link, day, firms):
    """一日两栏的全部行 (已解码); 两栏编号不相交; 栏由 announcementType 自明: relation 每段都是 0120xx, 全文一段都不是 (逐行断言)"""
    both = []
    for tab in TABS:
        for r in tab_rows(link, day, tab, firms):
            segs = {
                s.startswith(RELATION)
                for s in (r["announcementType"] or "").split("||")
            }
            assert segs == {tab == "relation"}, f"{day} {tab}: 类型码不能区分栏 {r}"
            both.append(r)
    assert len({r["announcementId"] for r in both}) == len(both), f"{day}: 两栏编号相交"
    return [convert(r, day) for r in both]


def convert(r, day):
    assert set(r) == FIELDS, f"响应字段变了: {set(r) ^ FIELDS}"
    for k in DROP_NULL:
        assert r[k] is None, (k, r)
    assert r["announcementContent"] in (None, ""), r
    for k, same in DROP_SAME.items():
        v, ref = r[k], r[same]
        trimmed = (
            isinstance(v, str)
            and isinstance(ref, str)
            and ref.startswith(v)
            and all(c in TRAIL for c in ref[len(v) :])
        )
        assert v in (None, ref) or trimmed, (k, r)
    assert re.fullmatch(r"(\w+(,\w+)*)?", r["secCode"] or ""), r
    assert day_of(r[VD]) == day, r
    s = lambda k: None if r[k] is None else str(r[k])
    o = lambda k: s(k) if r[k] is not None else s(OR[k])
    return {
        "secCode": s("secCode"),
        "secName": s("secName"),
        "tileSecName": o("tileSecName"),
        "orgId": s("orgId"),
        "announcementId": s("announcementId"),
        "announcementTitle": s("announcementTitle"),
        VD: (r[VD] + BEIJING) * 1_000_000,
        "adjunctUrl": s("adjunctUrl"),
        "adjunctSize": None if r["adjunctSize"] is None else int(r["adjunctSize"]),
        "adjunctType": s("adjunctType"),
        "columnId": s("columnId"),
        "pageColumn": s("pageColumn"),
        "announcementType": s("announcementType"),
        "associateAnnouncement": s("associateAnnouncement"),
    }


# ============================================================================
# 月: 分片 / 核对 / 原子落盘
# ============================================================================
def month_dir(ym):
    return f"{ym[0]:04d}-{ym[1]:02d}"


def shards(ym):
    """该月分片可能在的两处: 暂存区 / 已搬进的 output"""
    return [root / month_dir(ym) / f"{NAME}.parquet" for root in (STAGE, FUND)]


def verify(p, rows=None):
    """分片可放心用: schema 恰为 SCHEMA, 单 row group, 有行, vd 有 min/max 统计 (C++ mark 读它); rows 给了即核行数"""
    f = pq.ParquetFile(p)
    md = f.metadata
    assert f.schema_arrow.equals(SCHEMA), f"{p}: schema 不符\n{f.schema_arrow}"
    assert (
        md.num_row_groups == 1 and md.num_rows > 0
    ), f"{p}: row group {md.num_row_groups} / 行 {md.num_rows}"
    assert rows is None or md.num_rows == rows, f"{p}: 行数 {md.num_rows} ≠ {rows}"
    st = md.row_group(0).column(SCHEMA.get_field_index(VD)).statistics
    assert st is not None and st.has_min_max, f"{p}: {VD} 无统计"


def fsync_dir(d):
    fd = os.open(d, os.O_RDONLY)
    os.fsync(fd)
    os.close(fd)


def save(ym, rows):
    rows.sort(key=lambda r: (r[VD], r["announcementId"]))
    t = pa.Table.from_pylist(rows, SCHEMA)
    p = shards(ym)[0]
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".tmp")
    with open(tmp, "wb") as f:
        pq.write_table(
            t, f, compression="zstd", compression_level=3, row_group_size=t.num_rows
        )
        f.flush()
        os.fsync(f.fileno())
    verify(tmp, t.num_rows)
    os.replace(tmp, p)
    fsync_dir(p.parent)
    return t.num_rows, p.stat().st_size


def closed_months(today):
    out, (y, m) = [], START
    while True:
        last = dt.date(y, m, calendar.monthrange(y, m)[1])
        if last >= today - dt.timedelta(days=LOOKBACK):
            return out
        out.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def companies():
    """公司表 szse_stock.json (含退市) → [(代码, orgId)], 按 orgId 去重 (A / B 股共一个), 代码升序"""
    req = urllib.request.Request(
        f"http://{HOST}{STOCKS}", headers={"User-Agent": HDR["User-Agent"]}
    )
    seen = {}
    for x in json.load(urllib.request.urlopen(req, timeout=30))["stockList"]:
        seen.setdefault(x["orgId"], x["code"])
    return sorted((code, org) for org, code in seen.items())


def batches(firms):
    """[(代码, orgId)] → [(stock 参数, 该批 orgId 集)], 每批 ≤ STOCK_CHARS 字"""
    out, cur, orgs = [], "", set()
    for code, org in firms:
        item = f"{code},{org}"
        if cur and len(cur) + 1 + len(item) > STOCK_CHARS:
            out.append((cur, frozenset(orgs)))
            cur, orgs = "", set()
        cur = f"{cur};{item}" if cur else item
        orgs.add(org)
    if cur:
        out.append((cur, frozenset(orgs)))
    return out


# ============================================================================
# 主流程
# ============================================================================
def hold():
    """起手 (拉 / 搬同一把锁): 单实例 (flock, 进程怎么死内核都放锁) + 清本脚本的残留 (分片 / 出口池件的 .tmp); 返回锁件 (须活到进程结束)"""
    assert FUND.is_dir(), f"{FUND} 缺失"
    STAGE.mkdir(parents=True, exist_ok=True)
    lock = open(LOCK, "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        assert False, "另一个回补 / 搬迁进程在跑"
    for tmp in [*STAGE.glob(f"*/{NAME}.parquet.tmp"), IPS.with_name(IPS.name + ".tmp")]:
        if tmp.exists():
            print(f"清残留 {tmp}")
            tmp.unlink()
    return lock


def main():
    _lock = hold()
    all_months = closed_months(dt.date.today())
    have = {ym: [p for p in shards(ym) if p.exists()] for ym in all_months}
    for ym, ps in have.items():
        assert len(ps) <= 1, f"{month_dir(ym)}: 暂存区与 output 各有一份"
        for p in ps:
            verify(p)
    months = [ym for ym in all_months if not have[ym]]
    days = deque(
        f"{y:04d}-{m:02d}-{d:02d}"
        for y, m in months
        for d in range(1, calendar.monthrange(y, m)[1] + 1)
    )
    total_days = len(days)
    print(
        f"巨潮公告回补 → {STAGE}/<yyyy>-<mm>/{NAME}.parquet  已有 {len(all_months) - len(months)} 个月 (已核对), 待拉 {len(months)} 个月 / {total_days} 日"
        f"  (出口: 直连 + 代理 {PROXIES} 个, 每出口 {CONNS} 连接, 节拍 {GAP}s)"
    )
    if not months:
        return
    firms = companies()
    print(f"公司表 {len(firms)} 家 (板块一日超 {2 * CAP} 条时, 中段按公司批补)")

    pool, mu = Pool(), threading.Lock()
    side = "今日余" if pool.daily else "订单余"
    print(
        f"出口池: 接着用上次的代理 {len(pool.proxies)} 个 (快代理核对过剩余时长) · {side} {pool.left}"
        + (f" · 末次快代理失败: {pool.kdl.why}" if pool.kdl.why else "")
    )
    left = {ym: calendar.monthrange(*ym)[1] for ym in months}
    got = {ym: [] for ym in months}
    done = {"days": 0, "months": 0, "rows": 0}
    t0 = time.monotonic()

    def work():
        try:
            link = Link(pool)
            while True:
                with mu:
                    if not days:
                        return
                    day = days.popleft()
                rows = day_rows(link, day, firms)
                ym = (int(day[:4]), int(day[5:7]))
                with mu:
                    got[ym] += rows
                    left[ym] -= 1
                    done["days"] += 1
                    full = got.pop(ym) if left[ym] == 0 else None
                if full is not None:
                    n, size = save(ym, full)
                    with mu:
                        done["months"] += 1
                        done["rows"] += n
                    print(
                        f"\r\033[K  {month_dir(ym)}  {n:>7} 行  {size / 2**20:6.1f} MB",
                        flush=True,
                    )
        except BaseException:
            traceback.print_exc()
            print(
                "\n异常退出: 已落的分片完整可用, 在途的月未落盘; 查明后重跑即续",
                flush=True,
            )
            os._exit(1)

    def show():
        while True:
            time.sleep(2)
            el = time.monotonic() - t0
            with pool.cv:
                now = time.time()
                n_px = sum(e.up(now) for e in pool.proxies)
                direct = "直连" if pool.direct.up(now) else "直连冷却"
                st = (
                    f"请求 {pool.sent} (失败 {pool.sent - pool.ok}) {pool.sent / el:.1f}/s · {direct} + 代理 {n_px} · 已提 IP {pool.used}"
                    f" ({'今日余' if pool.daily else '订单余'} {pool.left})"
                    + (" · 提取失败" if now < pool.wait_until else "")
                )
            print(
                f"\r\033[K月 {done['months']}/{len(months)} · 日 {done['days']}/{total_days} · {st} · {el / 60:.0f} 分",
                end="",
                flush=True,
            )

    threading.Thread(target=show, daemon=True).start()
    ts = [
        threading.Thread(target=work, daemon=True) for _ in range((1 + PROXIES) * CONNS)
    ]
    for t in ts:
        t.start()
    try:
        while any(t.is_alive() for t in ts):
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n中断: 已落的分片完整可用, 在途的月未落盘; 重跑即续", flush=True)
        os._exit(130)
    missing = [
        month_dir(ym) for ym in all_months if not any(p.exists() for p in shards(ym))
    ]
    assert not missing, f"跑完仍缺: {missing}"
    print(
        f"\n完成: 本次 {done['months']} 个月 {done['rows']} 行, 请求 {pool.sent} 次, 用 IP {pool.used} 个, {(time.monotonic() - t0) / 60:.0f} 分钟;"
        f" 全部 {len(all_months)} 个已关月齐. SPECS 有了 {NAME} 后 INSTALL = True 再跑一次"
    )


def install():
    """暂存区 → output/data/fundamental: 先全部核对 (已关月全齐 / 两处不重 / 每片可用), 再逐片 rename (原子, mtime 不变 ⇒ 搬进去即 Frozen);
    搬到一半断了重跑即续 (已搬的月在 output, 余下的在暂存区). 全部搬完即清掉 data/ (只剩空的月目录 / 出口池件 / 锁件; 有别的即断言)"""
    _lock = hold()
    assert (
        f'{{"{NAME}",'
        in (ROOT / "cpp" / "src" / "fundamental" / "Spec.cpp").read_text()
    ), f"SPECS 还没有 {NAME} 一行: 现在搬进 output 会被开机整理问删"
    assert (
        os.stat(STAGE).st_dev == os.stat(FUND).st_dev
    ), "暂存区与 output 不在同一文件系统, rename 不原子"
    moves = []
    for ym in closed_months(dt.date.today()):
        src, dst = shards(ym)
        assert (
            src.exists() != dst.exists()
        ), f"{month_dir(ym)}: {'两处都有' if src.exists() else '两处都没有'}"
        if src.exists():
            verify(src)
            moves.append((src, dst))
    for src, dst in moves:
        dst.parent.mkdir(exist_ok=True)
        os.replace(src, dst)
        fsync_dir(dst.parent)
        print(f"  {src.parent.name}/{NAME}.parquet → output")
    for d in STAGE.iterdir():
        assert d.is_dir() and not any(d.iterdir()), f"暂存区还有别的: {d}"
        d.rmdir()
    STAGE.rmdir()
    IPS.unlink(missing_ok=True)
    LOCK.unlink()
    assert not any(DATA.iterdir()), f"data/ 还有别的: {list(DATA.iterdir())}"
    DATA.rmdir()
    print(f"搬迁 {len(moves)} 个分片; 已清掉 {DATA}")


if __name__ == "__main__":
    install() if INSTALL else main()
