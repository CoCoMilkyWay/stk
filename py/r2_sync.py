"""output/ → Cloudflare R2 选择性镜像 (本地为准: 云端多出 / 不同的文件一律删改)

云端  = R2 桶 BUCKET 下的 PREFIX, 布局同本地 output/ (cpp/include/disk/Disk.hpp); 凭据见 CONFIG, 只依赖 rclone 可执行文件
选中  = GROUPS 置 True 的组; 未选中组与 ALWAYS_EXCLUDE 命中的文件在云端一并删除
流程  = 列本地 / 云端 (只走 LIST, 不逐个 HEAD) → 本地比对得改动清单 → 按组列 本地 / 云端现在 / 之后 / 上传 / 删除 / 月费
        → 有删除则逐条列出并确认 → 按清单原样执行: 先传后删
比对  = 选中文件 云端没有 / 大小不同 / 本地 max(mtime, ctime) 晚于云端上传时刻 → 传; 云端有而选中集没有 → 删
        ctime 任何写入都会刷新 (tar 还原旧 mtime 也逃不掉): 只会多传, 不会漏传

用法: 改顶部 CONFIG 后 python py/r2_sync.py

拉取 (对端, 换只读令牌; copy 不删本地多出的文件, 本地重算的 features 等保留):
    RCLONE_S3_PROVIDER=Cloudflare RCLONE_S3_ENDPOINT=<ENDPOINT> \\
    RCLONE_S3_ACCESS_KEY_ID=<只读 ID> RCLONE_S3_SECRET_ACCESS_KEY=<只读密钥> \\
    rclone copy :s3:stk/stk-output <repo>/output --s3-no-check-bucket --s3-no-head --transfers 8 -P
"""

import json
import os
import shutil
import subprocess
import unicodedata
from datetime import datetime
from pathlib import Path

# ============================================================================
# CONFIG  (直接改这里)
# ============================================================================
# R2 令牌: Object Read & Write, 仅限 BUCKET
ENDPOINT = "https://2564a29a14f5af6be1c4fa3aa064175a.us.r2.cloudflarestorage.com"
ACCESS_KEY_ID = "f9ca88fe54ebda60fe3f7dff9682a839"
SECRET_ACCESS_KEY = "9dd4812308286e5228018da839961829af15b77899613a8aa66bfe1149ca4185"
BUCKET, PREFIX = "stk", "stk-output"

# 组 (相对 output/) → 是否同步
GROUPS = {
    "config": True,
    "data/orders": False,  # L2 逐笔 (~1.6T)
    "data/fundamental": True,  # 基本面 + bar1m (~43G)
    "data/quote": True,
    "data/foreign": True,  # 外盘唯一的历史
    "data/doc": True,
    "features": False,  # ← data 本地可重算 (~331G)
    "alpha": True,
    "agent": True,
    "market": True,
    "live": True,
    "run": False,  # 运行产物, 整删无损
}

# 不论选否都不出本机: 密钥 / 运行中原地改写的文件 / 崩溃残留 (.tmp 与墓碑)
ALWAYS_EXCLUDE = [
    "/config/live/.sudo_pass",
    "/config/agent/keys.json",
    "/data/quote/live.bin",
    "/data/foreign/seen.bin",
    "*.tmp",
    "*.trash.*/**",
]

# --s3-no-check-bucket: 令牌只有对象权限, 不许探 / 建桶
# --s3-no-head: R2 不支持上传后的 HEAD ?versionId= 校验 (501)
# --skip-links: data/doc 下指向仓库 doc/ 的符号链接
# --fast-list: 云端一次递归列举
FLAGS = [
    "--s3-no-check-bucket",
    "--s3-no-head",
    "--skip-links",
    "--fast-list",
    "--transfers=8",
    "--s3-chunk-size=64M",
    "--s3-upload-concurrency=8",
]

# R2 标准存储计价 (流量免费; 请求费在免费额度内, 不计)
PRICE_GB_MONTH, FREE_GB = 0.015, 10

OUTPUT = Path(__file__).resolve().parent.parent / "output"
# 匿名远端 (:s3:) 的参数全由环境变量给; 不读 rclone.conf
REMOTE = f":s3:{BUCKET}/{PREFIX}"
ENV = os.environ | {
    "RCLONE_CONFIG": os.devnull,
    "RCLONE_S3_PROVIDER": "Cloudflare",
    "RCLONE_S3_ENDPOINT": ENDPOINT,
    "RCLONE_S3_ACCESS_KEY_ID": ACCESS_KEY_ID,
    "RCLONE_S3_SECRET_ACCESS_KEY": SECRET_ACCESS_KEY,
}
PREVIEW = 50  # 待删清单最多打印条数
OTHER = "(其他)"  # 不属任何组的路径 (如 output/.gitignore), 总是删
KEYS = ("本地", "现在", "之后", "上传", "删除")  # 每组统计的量, 各为 [个数, 字节]
HEAD = ("本地", "云端现在", "云端之后", "本次上传", "本次删除", "月费")


# ============================================================================
# rclone
# ============================================================================
def _rclone(*args, capture=False, check=True, paths=None):
    """paths: 经 stdin 喂 --files-from-raw 的路径清单."""
    cmd = ["rclone", *args, *FLAGS]
    if paths is not None:
        cmd.append("--files-from-raw=-")
    stdin = None if paths is None else "\n".join(paths) + "\n"
    return subprocess.run(
        cmd, env=ENV, text=True, input=stdin, capture_output=capture, check=check
    )


def _ls(root, *args):
    """lsjson 全部文件. 云端前缀下无对象 = rclone 退出码 3."""
    args = ("lsjson", root, "-R", "--files-only", "--no-mimetype", *args)
    r = _rclone(*args, capture=True, check=False)
    assert r.returncode in (0, 3), r.stderr
    return json.loads(r.stdout or "[]")


def _list_local():
    """{路径: 字节}, 剔 ALWAYS_EXCLUDE (rclone 过滤口径)."""
    excl = [f"--filter=- {p}" for p in ALWAYS_EXCLUDE]
    return {o["Path"]: o["Size"] for o in _ls(str(OUTPUT), "--no-modtime", *excl)}


def _list_remote():
    """{路径: (字节, 上传时刻 epoch)}; --use-server-modtime 取 LIST 自带的 LastModified, 不 HEAD."""
    ts = lambda s: datetime.fromisoformat(s).timestamp()
    objs = _ls(REMOTE, "--use-server-modtime")
    return {o["Path"]: (o["Size"], ts(o["ModTime"])) for o in objs}


def _plan(local, remote):
    """(待传, 待删) 路径 (相对 output/ 与 REMOTE, 两侧同构); 口径见模块注释 '比对'."""
    want = {p: n for p, n in local.items() if GROUPS.get(_group(p), False)}

    def stale(p):
        if p not in remote or remote[p][0] != want[p]:
            return True
        st = (OUTPUT / p).stat()
        return max(st.st_mtime, st.st_ctime) > remote[p][1]

    return sorted(filter(stale, want)), sorted(p for p in remote if p not in want)


# ============================================================================
# 预览
# ============================================================================
def _size(n):
    for u in ("B", "KiB", "MiB", "GiB"):
        if abs(n) < 1024:
            return f"{n:.0f} {u}" if u == "B" else f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.2f} TiB"


def _width(s):
    return sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in s)


def _pad(s, w, right=True):
    fill = " " * (w - _width(s))
    return fill + s if right else s + fill


def _fee(n, free=0):
    return max(0.0, n / 1e9 - free) * PRICE_GB_MONTH


def _group(p):
    return next((g for g in GROUPS if p.startswith(g + "/")), OTHER)


def _stats(local, remote, put, dele):
    """组 → KEYS → [个数, 字节]. 本地 = 不论选否 (已剔 ALWAYS_EXCLUDE); 之后 = 现在 + 上传 (覆盖计差额) − 删除."""
    st = {g: {k: [0, 0] for k in KEYS} for g in (*GROUPS, OTHER)}

    def add(p, k, cnt, n):
        cell = st[_group(p)][k]
        cell[0] += cnt
        cell[1] += n

    for p, n in local.items():
        add(p, "本地", 1, n)
    for p, n in remote.items():
        add(p, "现在", 1, n)
        add(p, "之后", 1, n)
    for p in put:
        assert p in local, f"待传 {p} 不在本地清单"
        old = remote.get(p)
        add(p, "上传", 1, local[p])
        add(p, "之后", old is None, local[p] - (old or 0))
    for p in dele:
        assert p in remote, f"待删 {p} 不在云端清单"
        add(p, "删除", 1, remote[p])
        add(p, "之后", -1, -remote[p])
    return st


def _cells(s, fee):
    """一行的 HEAD 各格; 每格若干段, 段各自右对齐."""
    one = lambda c: (_size(c[1]) if c[0] else "-",)
    two = lambda c: (f"{c[0]} 个", _size(c[1])) if c[0] else ("", "-")
    return [
        *map(one, (s["本地"], s["现在"], s["之后"])),
        two(s["上传"]),
        two(s["删除"]),
        (fee,),
    ]


def _print_table(st):
    """一行一组 ([x] 选中 / [ ] 未选; 全空的组不列), 末行合计.
    月费: 选中组 = 云端之后; 未选组 = 若选中 (按本地); 合计 = 云端之后扣免费额度.
    列宽按内容收到最紧, 列间 2 空格."""
    rows = []
    for g, s in st.items():
        if all(c == [0, 0] for c in s.values()):
            continue
        on = GROUPS.get(g, True)
        n = s["之后" if on else "本地"][1]
        fee = "-" if not n else f"${_fee(n):.2f}" if on else f"若选 ${_fee(n):.2f}"
        mark = "    " if g == OTHER else "[x] " if on else "[ ] "
        rows.append((mark + g, _cells(s, fee)))
    total = {k: [sum(s[k][i] for s in st.values()) for i in (0, 1)] for k in KEYS}
    rows.append(("    合计", _cells(total, f"${_fee(total['之后'][1], FREE_GB):.2f}")))

    cols = range(len(HEAD))
    wp = [
        [max(_width(r[k][i]) for _, r in rows) for i in range(len(rows[0][1][k]))]
        for k in cols
    ]
    wc = [max(sum(wp[k]) + len(wp[k]) - 1, _width(HEAD[k])) for k in cols]
    w0 = max(_width(name) for name, _ in rows)
    cell = lambda k, parts: _pad(
        " ".join(_pad(p, w) for p, w in zip(parts, wp[k])), wc[k]
    )

    print(_pad("", w0) + "".join("  " + _pad(HEAD[k], wc[k]) for k in cols))
    for name, r in rows:
        print(_pad(name, w0, right=False) + "".join("  " + cell(k, r[k]) for k in cols))
    print(
        f"\n月费 ${PRICE_GB_MONTH}/GB·月, 流量免费; 合计扣免费 {FREE_GB} GB; 未选组 = 若选中的月费"
    )


# ============================================================================
# 主流程
# ============================================================================
def main():
    assert shutil.which("rclone"), "rclone 未安装"
    assert OUTPUT.is_dir(), f"{OUTPUT} 缺失"

    print(f"{OUTPUT} → {REMOTE}\n")
    print("  列本地 / 云端 ...", end="", flush=True)
    local, remote = _list_local(), _list_remote()
    put, dele = _plan(local, remote)
    remote = {p: n for p, (n, _) in remote.items()}
    print(
        f"\r\033[K  本地 {len(local)} 个 · {_size(sum(local.values()))}  "
        f"云端 {len(remote)} 个 · {_size(sum(remote.values()))}\n"
    )
    _print_table(_stats(local, remote, put, dele))
    if not put and not dele:
        print("\n已一致")
        return

    if dele:
        print(f"\n待删 {len(dele)} 个:")
        for p in dele[:PREVIEW]:
            print(f"  - {p}  ({_size(remote[p])})")
        if len(dele) > PREVIEW:
            print(f"  ... 另 {len(dele) - PREVIEW} 个")
        ans = input(f"确认删除云端 {len(dele)} 个文件? [Y/n] ").strip().lower()
        if ans not in ("", "y"):
            print("已取消")
            return

    if put:
        print(f"\n上传 {len(put)} 个 ...")
        args = ("copy", str(OUTPUT), REMOTE, "--no-check-dest", "--no-traverse")
        _rclone(*args, "--progress", "--stats-one-line", paths=put)
    if dele:
        print(f"\n删除 {len(dele)} 个 ...")
        _rclone("delete", REMOTE, "-v", paths=dele)
    print("\n完成")


if __name__ == "__main__":
    main()
