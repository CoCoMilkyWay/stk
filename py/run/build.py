"""CMake 配置 + 构建 (clang + Ninja); compile_commands.json 拷到 cpp/ 供 clangd"""

import shutil
import subprocess
from pathlib import Path

CPP_DIR = Path(__file__).resolve().parents[2] / "cpp"


def build(project_dir: Path, mode: str, cuda: bool) -> None:
    ninja = shutil.which("ninja")
    assert ninja, "PATH 中找不到 ninja"
    configure = [
        "cmake",
        "-S",
        ".",
        "-B",
        "build",
        "-G",
        "Ninja",
        f"-DCMAKE_MAKE_PROGRAM:FILEPATH={ninja}",
        "-DCMAKE_CXX_COMPILER=clang++",
        "-DCMAKE_C_COMPILER=clang",
        f"-DBUILD_MODE={mode.upper()}",
        f"-DGPU_BACKEND={'CUDA' if cuda else 'Stub'}",
    ]
    subprocess.run(configure, cwd=project_dir, check=True)
    shutil.copy(project_dir / "build" / "compile_commands.json", CPP_DIR)
    subprocess.run(["cmake", "--build", "build", "--parallel"], cwd=project_dir, check=True)
