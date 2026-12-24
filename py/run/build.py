"""CMake 配置 + 构建 (clang + Ninja); compile_commands.json 拷到 cpp/ 供 clangd"""

import shutil
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory

CPP_DIR = Path(__file__).resolve().parents[2] / "cpp"

# run.py 的 MODE → cmake/Options.cmake 选择轴 BUILD_MODE
BUILD_MODE = {
    "tsan": "TSAN",
    "debug": "DEBUG",
    "profile": "PROFILE",
    "assert": "ASSERT",
    "production": "PRODUCTION",
}


def _check_ninja_deps(build_dir: Path) -> None:
    deps = build_dir / ".ninja_deps"
    if not deps.is_file():
        return

    # Ninja 读日志时会原地截断坏记录。用空构建图检查副本, 隔离 .ninja_log 的同名警告。
    with TemporaryDirectory() as tmp:
        probe = Path(tmp)
        (probe / "build.ninja").touch()
        shutil.copyfile(deps, probe / deps.name)
        result = subprocess.run(
            ["ninja", "-t", "deps"],
            cwd=probe,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            check=True,
        )
    if b"premature end of file; recovering" in result.stderr:
        backup = deps.with_name(f"{deps.name}.bad.{time.time_ns()}")
        deps.rename(backup)
        print(f"Ninja 依赖缓存损坏, 已移至 {backup}, 本轮重建", flush=True)


def build(project_dir: Path, mode: str, cuda: bool) -> None:
    build_mode = BUILD_MODE[mode]
    gpu_backend = "CUDA" if cuda else "Stub"
    print(f"BUILD_MODE: {build_mode}, GPU_BACKEND: {gpu_backend}")

    configure = [
        "cmake",
        "-S",
        ".",
        "-B",
        "build",
        "-G",
        "Ninja",
        "-DCMAKE_CXX_COMPILER=clang++",
        "-DCMAKE_C_COMPILER=clang",
        f"-DBUILD_MODE={build_mode}",
        f"-DGPU_BACKEND={gpu_backend}",
    ]
    make = ["cmake", "--build", "build", "--parallel"]
    subprocess.run(configure, cwd=project_dir, check=True)
    _check_ninja_deps(project_dir / "build")
    shutil.copy(
        project_dir / "build" / "compile_commands.json",
        CPP_DIR / "compile_commands.json",
    )
    subprocess.run(make, cwd=project_dir, check=True)
