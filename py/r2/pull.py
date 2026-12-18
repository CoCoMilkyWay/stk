"""Cloudflare R2 → output/ 增量拉取 (push.py 推送的对端; 纯标准库, 只需 python3)

云端  = R2 桶 BUCKET 下的 PREFIX, 布局同本地 output/; 凭据见 s3.py
比对  = 本地缺 → 新增; 大小或 ETag (s3.py) 不同时: 云端 LastModified 晚于本地 mtime → 覆盖,
        否则本地较新 (改了未推) → 跳过并列出; 只增不删, 本地多出的文件 (如重算的 features) 不动
落盘  = <文件>.tmp 写完校验大小与 ETag → mtime 置为 LastModified → 改名 → ETag 记入缓存;
        中断只留 .tmp, 重跑时该文件整个重下

用法: python py/r2/pull.py
"""

import os
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_EXCEPTION
from pathlib import Path

import s3

# ============================================================================
# CONFIG  (直接改这里; 凭据 / 桶见 s3.py)
# ============================================================================
OUTPUT = Path(__file__).resolve().parents[2] / "output"
WORKERS = 16  # 并发下载文件数
PREVIEW = 20  # 覆盖 / 本地较新清单各最多打印条数


# ============================================================================
# 比对 / 下载
# ============================================================================
def _plan(remote):
    """(新增, 覆盖, 本地较新) 相对路径; 口径见模块注释 '比对'. 大小相同者才算 ETag."""
    new, diff, same = [], [], []
    for rel, (n, _, _) in remote.items():
        p = OUTPUT / rel
        if not p.exists():
            new.append(rel)
        else:
            (same if p.stat().st_size == n else diff).append(rel)
    tags = s3.etags([OUTPUT / r for r in same])
    diff += [r for r in same if tags[OUTPUT / r] != remote[r][2]]
    newer = lambda r: remote[r][1] > (OUTPUT / r).stat().st_mtime
    upd, ahead = [r for r in diff if newer(r)], [r for r in diff if not newer(r)]
    return sorted(new), sorted(upd), sorted(ahead)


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
            f"\r\033[K  {self.nf}/{self.files} 个  {s3.size(self.nb)} / {s3.size(self.total)}"
            f"  {s3.size(v)}/s  ETA {eta // 60}m{eta % 60:02d}s",
            end="",
            flush=True,
        )


def _get(rel, size, ts, tag, prog):
    """落盘并校验, 返回 (路径, ETag)."""
    dst = OUTPUT / rel
    tmp = dst.with_name(dst.name + ".tmp")
    dst.parent.mkdir(parents=True, exist_ok=True)
    h = s3.ETag(size)
    with s3.get(rel) as r, open(tmp, "wb") as f:
        while chunk := r.read(1 << 20):
            f.write(chunk)
            h.update(chunk)
            prog.add(len(chunk))
    assert tmp.stat().st_size == size, f"{rel}: 大小 {tmp.stat().st_size} ≠ 云端 {size}"
    assert h.hexdigest() == tag, f"{rel}: ETag {h.hexdigest()} ≠ 云端 {tag}"
    os.utime(tmp, (ts, ts))
    os.replace(tmp, dst)
    prog.add(file=True)
    return dst, tag


def _preview(ps, mark):
    for p in ps[:PREVIEW]:
        print(f"    {mark} {p}")
    if len(ps) > PREVIEW:
        print(f"    ... 另 {len(ps) - PREVIEW} 个")


# ============================================================================
# 主流程
# ============================================================================
def main():
    print(f"r2://{s3.BUCKET}/{s3.PREFIX} → {OUTPUT}\n")
    remote = s3.list_objects()
    new, upd, ahead = _plan(remote)
    total = lambda ps: sum(remote[p][0] for p in ps)
    print(f"\n  新增 {len(new)} 个 · {s3.size(total(new))}")
    print(f"  覆盖 {len(upd)} 个 · {s3.size(total(upd))}  (云端较新)")
    _preview(upd, "~")
    print(f"  跳过 {len(ahead)} 个  (本地较新, 改了未推)")
    _preview(ahead, "!")
    todo = new + upd
    if not todo:
        print("\n已一致")
        return

    need, free = (
        total(todo),
        shutil.disk_usage(OUTPUT if OUTPUT.exists() else OUTPUT.parent).free,
    )
    assert need < free, f"磁盘不足: 需 {s3.size(need)}, 余 {s3.size(free)}"
    print()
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
    s3.remember(got)
    print("\n\n完成")


if __name__ == "__main__":
    main()
