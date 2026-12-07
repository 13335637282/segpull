"""Optional build of the segpull C++ worker kernel.

The extension is *optional*: this command deliberately turns compiler and
linker failures into warnings so ``pip install segpull`` still
installs the pure-Python fallback on machines without a C++ toolchain.
"""

from __future__ import annotations

import os
import shutil
import sys

from setuptools import Extension, setup
from setuptools.command.build_ext import build_ext


class OptionalBuildExt(build_ext):
    """Build the native extension when possible, otherwise keep going."""

    def finalize_options(self) -> None:
        super().finalize_options()
        # Windows Pythons are normally built with MSVC.  If MSVC is absent but
        # MinGW is on PATH, use it automatically; otherwise let the build fail
        # softly in run()/build_extension().
        if (
            os.name == "nt"
            and not self.compiler
            and shutil.which("cl") is None
            and shutil.which("g++") is not None
        ):
            self.compiler = "mingw32"

    def build_extension(self, ext: Extension) -> None:
        """Build one extension, downgrading failures to warnings.

        Args:
            ext (Extension): 待构建的扩展模块描述。English: extension module to build.
        """

        try:
            compiler_type = getattr(self.compiler, "compiler_type", "")
            if "msvc" in compiler_type:
                ext.extra_compile_args = ["/std:c++17", "/O2", "/EHsc"]
                ext.extra_link_args = []
            else:
                ext.extra_compile_args = ["-std=c++17", "-O2"]
                if "mingw" in compiler_type:
                    # MinGW needs its pthread runtime linked statically;
                    # otherwise the .pyd requires libwinpthread-1.dll.
                    ext.extra_link_args = [
                        "-static-libgcc",
                        "-static-libstdc++",
                        "-Wl,-Bstatic",
                        "-lwinpthread",
                        "-Wl,-Bdynamic",
                    ]
            super().build_extension(ext)
        except Exception as exc:  # noqa: BLE001 - optional component
            self._warn(exc)

    def run(self) -> None:
        try:
            super().run()
        except Exception as exc:  # noqa: BLE001 - optional component
            self._warn(exc)

    @staticmethod
    def _warn(exc: BaseException) -> None:
        """Print a non-fatal build warning.

        Args:
            exc (BaseException): 导致原生扩展构建失败的异常。English: exception from the optional build.
        """

        print(
            "warning: optional segpull C++ extension was not built "
            f"({type(exc).__name__}: {exc}).",
            file=sys.stderr,
        )
        print(
            "warning: segpull will use the pure-Python thread backend instead.",
            file=sys.stderr,
        )


setup(
    ext_modules=[
        Extension(
            "segpull._native",
            sources=["native/segpull_native.cpp"],
            language="c++",
            extra_compile_args=["-std=c++17", "-O2"],
        )
    ],
    cmdclass={"build_ext": OptionalBuildExt},
)
