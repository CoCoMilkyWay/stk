"""Build & Run Pipeline (Linux)

Usage:
    Set MODE / BUILD, then: python run.py
"""

import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from py.run import build, launch

# ============================================================================
# Configuration
# ============================================================================
APP_NAME = "main"

# Build & Run mode:
#   MODE          优化  调试符号  断言  运行方式                     产出
#   "tsan"        -O1   -g        开    ThreadSanitizer, 首错即停    output/run/shell/tsan_report.log
#   "debug"       -O0   -g        开    gdb 托管, 崩溃抓全线程栈     output/run/shell/crash_stacks.txt
#   "profile"     -O2   -g        开    Tracy 剖析 (自动拉起 UI)     -
#   "assert"      -O2   -         开    直接运行                     -
#   "production"  -O2   -         关    直接运行 (NDEBUG)            -
MODE = "assert"

BUILD = True
FORMAT = True
LINT = False

# 因子 GPU 后端 (lib/factor/*/Gpu.cuh, nvcc): 与上面的模式正交. ON 需要完整 CUDA Toolkit (nvcc + CCCL),
# op_check 与 app_main (Alpha→Operators 页 GPU 列) 一并链 cudart; OFF 链 stub, GPU 列显示 n/a.
ENABLE_CUDA = True

REPO_ROOT = Path(__file__).resolve().parent
PROJECT_DIR = REPO_ROOT / "cpp" / "projects" / APP_NAME
BUILD_DIR = PROJECT_DIR / "build"
BINARY = BUILD_DIR / "bin" / f"app_{APP_NAME}"


def _git(*args):
    return subprocess.run(
        ["git", *args], capture_output=True, text=True, check=True
    ).stdout


def _git_paths(*args):
    return [p for p in _git(*args, "-z").split("\0") if p]


def _prune_untracked():
    """Offer to delete files that are neither tracked nor gitignored, one by one; then drop empty untracked directories."""
    for path in _git_paths("ls-files", "--others", "--exclude-standard"):
        if input(f"  delete untracked {path}? [Y/n] ").strip() in ("", "y", "Y"):
            os.remove(path)
    for top in _git_paths("ls-files", "--others", "--exclude-standard", "--directory"):
        if not top.endswith("/"):
            continue
        for path, _, _ in os.walk(top, topdown=False):
            if not os.listdir(path):
                print(f"  delete empty {path}")
                os.rmdir(path)


OWNER_MACHINES = {"352815a212a64c84b3fa1ae1a62d9a29"}


def _purge_account():
    """Not an owner machine: delete account data (output/live, output/config/live/ui.json)."""
    if Path("/etc/machine-id").read_text().strip() in OWNER_MACHINES:
        return
    shutil.rmtree(REPO_ROOT / "output" / "live", ignore_errors=True)
    (REPO_ROOT / "output" / "config" / "live" / "ui.json").unlink(missing_ok=True)


# 本脚本拉起的进程树都继承它, 父进程死后被收养的孤儿也认得出
RUN_MARK = ("STK_RUN", str(REPO_ROOT))


def _residual_processes():
    """Other processes that run a binary inside the repo, or descend from a run.py of this repo."""
    mark = "=".join(RUN_MARK).encode()
    found = {}
    for proc in Path("/proc").glob("[0-9]*"):
        pid = int(proc.name)
        if pid == os.getpid():
            continue
        try:  # 别人的进程读不了, 扫描途中的进程可能已退出
            exe = Path(os.readlink(proc / "exe"))
            env = (proc / "environ").read_bytes().split(b"\0")
        except OSError:
            continue
        if exe.is_relative_to(REPO_ROOT) or mark in env:
            found[pid] = exe
    return found


def _cleanup_processes():
    """SIGKILL every residual process and wait until all of them are gone."""
    deadline = time.time() + 10
    while found := _residual_processes():
        assert time.time() < deadline, f"cannot kill: {found}"
        for pid, exe in found.items():
            print(f"  kill {pid} {exe}")
            subprocess.run(["kill", "-KILL", str(pid)], capture_output=True)
        time.sleep(0.3)


def main():
    assert MODE in launch.MODES, MODE
    assert BUILD or BINARY.is_file(), f"binary not found: {BINARY}"
    os.chdir(REPO_ROOT)
    os.environ.update([RUN_MARK])

    print("Cleanup...")
    _cleanup_processes()
    _purge_account()

    if FORMAT:
        print("\nFormatting...")
        subprocess.run([sys.executable, "py/cpp/format.py"], check=True)

    if LINT:
        print("\nLinting...")
        subprocess.run([sys.executable, "py/cpp/lint.py"], check=True)

    print("\nScanning untracked...")
    _prune_untracked()

    if BUILD:
        print("\nBuilding...")
        build.build(PROJECT_DIR, MODE, ENABLE_CUDA)

    print("\nRunning...")
    sys.exit(launch.launch(MODE, BINARY, BUILD_DIR))


if __name__ == "__main__":
    main()
