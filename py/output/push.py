"""output/ → Cloudflare R2 选择性镜像 (本地为准: 云端多出 / 不同的文件一律删改)

云端  = R2 桶 BUCKET 下的 PREFIX, 布局同本地 output/ (cpp/src/lib/disk/Disk.hpp); 凭据 / 同步口径见 common.py
选中  = common.GROUPS 置 True 的组; 未选中组与 ALWAYS_EXCLUDE 命中的文件在云端一并删除
流程  = 列本地 / 云端 (纯标准库, 只走 LIST, 不逐个 HEAD) → 本地比对得改动清单 → 按组列 本地 / 云端现在 / 之后 / 上传 / 删除 / 月费
        → 有删除则按通配归组列出并确认 → 按清单原样执行 (rclone): 先传后删
比对  = 选中文件 云端没有 / 大小不同 / ETag (common.py) 不同 → 传; 云端有而选中集没有 → 删

用法: python py/output/push.py (同步哪些组改 common.py); 对端拉取见 pull.py
"""

import os
import shutil
import subprocess
import unicodedata
from pathlib import Path

import common

# ============================================================================
# CONFIG  (直接改这里; 凭据 / 同步口径见 common.py)
# ============================================================================
# --s3-no-check-bucket: 令牌只有对象权限, 不许探 / 建桶
# --s3-no-head: R2 不支持上传后的 HEAD ?versionId= 校验 (501)
# --skip-links: data/doc 下指向仓库 doc/ 的符号链接
# --s3-upload-cutoff / --s3-chunk-size: 锁定分片口径, 云端 ETag 才与 common.ETag 本地算法一致
FLAGS = [
    "--s3-no-check-bucket",
    "--s3-no-head",
    "--skip-links",
    "--transfers=8",
    f"--s3-upload-cutoff={common.CUTOFF >> 20}M",
    f"--s3-chunk-size={common.CHUNK >> 20}M",
    "--s3-upload-concurrency=8",
]

# R2 标准存储计价 (流量免费; 请求费在免费额度内, 不计)
PRICE_GB_MONTH, FREE_GB = 0.015, 10

OUTPUT = Path(__file__).resolve().parents[2] / "output"
# 匿名远端 (:s3:) 的参数全由环境变量给; 不读 rclone.conf
REMOTE = f":s3:{common.BUCKET}/{common.PREFIX}"
ENV = os.environ | {
    "RCLONE_CONFIG": os.devnull,
    "RCLONE_S3_PROVIDER": "Cloudflare",
    "RCLONE_S3_ENDPOINT": common.ENDPOINT,
    "RCLONE_S3_ACCESS_KEY_ID": common.ACCESS_KEY_ID,
    "RCLONE_S3_SECRET_ACCESS_KEY": common.SECRET_ACCESS_KEY,
}
KEYS = ("本地", "现在", "之后", "上传", "删除")  # 每组统计的量, 各为 [个数, 字节]
HEAD = ("本地", "云端现在", "云端之后", "本次上传", "本次删除", "月费")


# ============================================================================
# 比对 / rclone
# ============================================================================
def _plan(local, remote):
    """(待传, 待删) 路径 (相对 output/ 与 REMOTE, 两侧同构); 口径见模块注释 '比对'. 大小相同者才算 ETag."""
    want = {p: n for p, n in local.items() if common.selected(p)}
    same = [p for p, n in want.items() if p in remote and remote[p][0] == n]
    tags = common.etags([OUTPUT / p for p in same])

    def stale(p):
        return p not in remote or remote[p][0] != want[p] or tags[OUTPUT / p] != remote[p][1]

    return sorted(filter(stale, want)), sorted(p for p in remote if p not in want)


def _rclone(*args, paths):
    """paths: 经 stdin 喂 --files-from-raw 的路径清单."""
    cmd = ["rclone", *args, *FLAGS, "--files-from-raw=-"]
    subprocess.run(cmd, env=ENV, text=True,
                   input="\n".join(paths) + "\n", check=True)


# ============================================================================
# 预览
# ============================================================================
def _width(s):
    return sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in s)


def _pad(s, w, right=True):
    fill = " " * (w - _width(s))
    return fill + s if right else s + fill


def _fee(n, free=0):
    return max(0.0, n / 1e9 - free) * PRICE_GB_MONTH


def _stats(local, remote, put, dele):
    """组 → KEYS → [个数, 字节]. 本地 = 不论选否 (已剔 ALWAYS_EXCLUDE); 之后 = 现在 + 上传 (覆盖计差额) − 删除."""
    st = {g: {k: [0, 0] for k in KEYS} for g in (*common.GROUPS, common.OTHER)}

    def add(p, k, cnt, n):
        cell = st[common.group(p)][k]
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
    def one(c):
        return (common.size(c[1]) if c[0] else "-",)

    def two(c):
        return (f"{c[0]} 个", common.size(c[1])) if c[0] else ("", "-")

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
        on = common.GROUPS.get(g, True)
        n = s["之后" if on else "本地"][1]
        fee = "-" if not n else f"${_fee(n):.2f}" if on else f"若选 ${_fee(n):.2f}"
        mark = "    " if g == common.OTHER else "[x] " if on else "[ ] "
        rows.append((mark + g, _cells(s, fee)))
    total = {k: [sum(s[k][i] for s in st.values())
                 for i in (0, 1)] for k in KEYS}
    rows.append(
        ("    合计", _cells(total, f"${_fee(total['之后'][1], FREE_GB):.2f}")))

    cols = range(len(HEAD))
    wp = [
        [max(_width(r[k][i]) for _, r in rows)
         for i in range(len(rows[0][1][k]))]
        for k in cols
    ]
    wc = [max(sum(wp[k]) + len(wp[k]) - 1, _width(HEAD[k])) for k in cols]
    w0 = max(_width(name) for name, _ in rows)

    def cell(k, parts):
        return _pad(" ".join(_pad(p, w) for p, w in zip(parts, wp[k])), wc[k])

    print(_pad("", w0) + "".join("  " + _pad(HEAD[k], wc[k]) for k in cols))
    for name, r in rows:
        print(_pad(name, w0, right=False) +
              "".join("  " + cell(k, r[k]) for k in cols))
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
    local, remote = common.list_local(OUTPUT), common.list_remote()
    put, dele = _plan(local, remote)
    remote = {p: v[0] for p, v in remote.items()}
    print()
    _print_table(_stats(local, remote, put, dele))
    if not put and not dele:
        print("\n已一致")
        return

    if dele:
        print(f"\n待删 {len(dele)} 个 · {common.size(sum(remote[p] for p in dele))}:")
        common.show(dele, remote, "-")
        ans = input(f"确认删除云端 {len(dele)} 个文件? [Y/n] ").strip().lower()
        if ans not in ("", "y"):
            print("已取消")
            return

    if put:
        print(f"\n上传 {len(put)} 个 ...")
        args = ("copy", str(OUTPUT), REMOTE,
                "--no-check-dest", "--no-traverse")
        _rclone(*args, "--progress", "--stats-one-line", paths=put)
    if dele:
        print(f"\n删除 {len(dele)} 个 ...")
        _rclone("delete", REMOTE, "-v", paths=dele)
    print("\n完成")


if __name__ == "__main__":
    main()
