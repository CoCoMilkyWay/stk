"""Cloudflare R2 → output/ 增量拉取 (push.py 推送的对端; 纯标准库, 只需 python3)

云端  = R2 桶 BUCKET 下的 PREFIX, 布局同本地 output/; 凭据见 s3.py
比对  = 本地缺 → 新增; 大小不同 / mtime (秒) ≠ 云端 LastModified → 覆盖 (冲突以云端为准)
        落盘后 mtime 置为 LastModified, 下次即跳过; 只增不删, 本地多出的文件 (如重算的 features) 不动
落盘  = <文件>.tmp 写完校验大小 → 置 mtime → 改名; 中断只留 .tmp, 重跑时该文件整个重下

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
PREVIEW = 20  # 覆盖清单最多打印条数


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
            f"\r\033[K  {self.nf}/{self.files} 个  {s3.size(self.nb)} / {s3.size(self.total)}"
            f"  {s3.size(v)}/s  ETA {eta // 60}m{eta % 60:02d}s",
            end="",
            flush=True,
        )


def _get(rel, size, ts, prog):
    dst = OUTPUT / rel
    tmp = dst.with_name(dst.name + ".tmp")
    dst.parent.mkdir(parents=True, exist_ok=True)
    with s3.get(rel) as r, open(tmp, "wb") as f:
        while chunk := r.read(1 << 20):
            f.write(chunk)
            prog.add(len(chunk))
    assert tmp.stat().st_size == size, f"{rel}: 大小 {tmp.stat().st_size} ≠ 云端 {size}"
    os.utime(tmp, (ts, ts))
    os.replace(tmp, dst)
    prog.add(file=True)


# ============================================================================
# 主流程
# ============================================================================
def main():
    print(f"r2://{s3.BUCKET}/{s3.PREFIX} → {OUTPUT}\n")
    remote = s3.list_objects()
    new, upd = _plan(remote)
    total = lambda ps: sum(remote[p][0] for p in ps)
    print(f"  新增 {len(new)} 个 · {s3.size(total(new))}")
    print(f"  覆盖 {len(upd)} 个 · {s3.size(total(upd))}  (与云端不符, 以云端为准)")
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
    assert need < free, f"磁盘不足: 需 {s3.size(need)}, 余 {s3.size(free)}"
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
