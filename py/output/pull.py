"""Cloudflare R2 → output/ 镜像拉取 (push.py 推送的对端, 云端为准; 纯标准库, 只需 python3)

云端  = R2 桶 BUCKET 下的 PREFIX, 布局同本地 output/; 凭据 / 同步口径见 common.py
本地  = 口径内的文件 (选中组, 剔 ALWAYS_EXCLUDE 与符号链接); 未选中组 (如重算的 features) 不碰
比对  = 本地缺 → 新增; 大小或 ETag (common.py) 不同 → 覆盖 (不论本地新旧); 云端没有 → 删除
流程  = 列云端 / 本地 → 比对 → 三份清单按通配归组列出 → 有删除则确认 → 先下后删
落盘  = 写 TMP 下的同名文件 (output/ 的同级目录: 在 output/ 外免被主程序当残留清掉, 又与 output/ 同盘) → 校验大小与 ETag
        → 改名换上 → ETag 记入缓存; 下载完 (含中断) 即删 TMP, 被强杀留下的残余下次开跑先清

用法: python py/output/pull.py
"""

import os
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_EXCEPTION
from pathlib import Path

import common

# ============================================================================
# CONFIG  (直接改这里; 凭据 / 同步口径见 common.py)
# ============================================================================
OUTPUT = Path(__file__).resolve().parents[2] / "output"
TMP = OUTPUT.parent / ".r2-pull"
WORKERS = 16  # 并发下载文件数


# ============================================================================
# 比对 / 下载
# ============================================================================
def _plan(remote, local):
    """(新增, 覆盖, 删除) 路径 (相对 REMOTE 与 output/, 两侧同构); 口径见模块注释 '比对'. 大小相同者才算 ETag."""
    same = [p for p, n in local.items() if p in remote and remote[p][0] == n]
    tags = common.etags([OUTPUT / p for p in same])

    def stale(p):
        return remote[p][0] != local[p] or tags[OUTPUT / p] != remote[p][1]

    new = sorted(p for p in remote if p not in local)
    upd = sorted(p for p in remote if p in local and stale(p))
    return new, upd, sorted(p for p in local if p not in remote)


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
            f"\r\033[K  {self.nf}/{self.files} 个  {common.size(self.nb)} / {common.size(self.total)}"
            f"  {common.size(v)}/s  ETA {eta // 60}m{eta % 60:02d}s",
            end="",
            flush=True,
        )


def _get(rel, size, tag, prog):
    """落盘并校验, 返回 (路径, ETag)."""
    dst, tmp = OUTPUT / rel, TMP / rel
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp.parent.mkdir(parents=True, exist_ok=True)
    h = common.ETag(size)
    with common.get(rel) as r, open(tmp, "wb") as f:
        while chunk := r.read(1 << 20):
            f.write(chunk)
            h.update(chunk)
            prog.add(len(chunk))
    assert tmp.stat().st_size == size, f"{rel}: 大小 {tmp.stat().st_size} ≠ 云端 {size}"
    assert h.hexdigest() == tag, f"{rel}: ETag {h.hexdigest()} ≠ 云端 {tag}"
    os.replace(tmp, dst)
    prog.add(file=True)
    return dst, tag


def _fetch(todo, remote, need):
    """并发下载 todo; 全部落盘后 ETag 记入缓存."""
    prog, got = _Progress(len(todo), need), {}
    with ThreadPoolExecutor(WORKERS) as ex:
        pending = {ex.submit(_get, p, *remote[p], prog) for p in todo}
        while pending:
            done, pending = wait(pending, timeout=0.5, return_when=FIRST_EXCEPTION)
            prog.show()
            for f in done:
                if f.exception():
                    ex.shutdown(cancel_futures=True)
                    raise f.exception()
                got.update([f.result()])
    common.remember(got)
    print()


# ============================================================================
# 主流程
# ============================================================================
def main():
    OUTPUT.mkdir(exist_ok=True)
    if TMP.exists():
        shutil.rmtree(TMP)

    print(f"r2://{common.BUCKET}/{common.PREFIX} → {OUTPUT}\n")
    remote, local = common.list_remote(), common.list_local(OUTPUT, only_selected=True)
    new, upd, dele = _plan(remote, local)
    sizes = {p: v[0] for p, v in remote.items()}

    def total(ps):
        return sum(sizes[p] for p in ps)

    print(f"\n  新增 {len(new)} 个 · {common.size(total(new))}")
    common.show(new, sizes, "+")
    print(f"  覆盖 {len(upd)} 个 · {common.size(total(upd))}  (与云端不符)")
    common.show(upd, sizes, "~")
    print(
        f"  删除 {len(dele)} 个 · {common.size(sum(local[p] for p in dele))}  (云端没有)"
    )
    common.show(dele, local, "-")
    todo = new + upd
    if not todo and not dele:
        print("\n已一致")
        return

    if dele:
        ans = input(f"\n确认删除本地 {len(dele)} 个文件? [Y/n] ").strip().lower()
        if ans not in ("", "y"):
            print("已取消")
            return

    if todo:
        need, free = total(todo), shutil.disk_usage(OUTPUT).free
        assert need < free, f"磁盘不足: 需 {common.size(need)}, 余 {common.size(free)}"
        print(f"\n下载 {len(todo)} 个 ...")
        TMP.mkdir()
        try:
            assert (
                TMP.stat().st_dev == OUTPUT.stat().st_dev
            ), f"{TMP} 与 {OUTPUT} 不同盘, 改名换上不原子"
            _fetch(todo, remote, need)
        finally:
            shutil.rmtree(TMP)
    if dele:
        print(f"\n删除 {len(dele)} 个 ...")
        for p in dele:
            (OUTPUT / p).unlink()
    print("\n完成")


if __name__ == "__main__":
    main()
