# AGENTS.md

面向在本仓库中工作的编码 Agent 的工程说明。修改代码前先读完本文件；它与 `README.md` 一起构成仓库约定。

## 项目定位

`segpull` 是一个零运行时依赖的 Python 3.11–3.14 HTTP 大文件下载库：

- Python 负责 HTTP 探测、Range 规划、断点状态、限速、校验、分片合并和 CLI。
- 可选 C++17（CPython C API）后端负责线程创建和 worker 池调度。
- 没有原生扩展、编译失败或加载失败时，自动使用等价的纯 Python 后端。

不得引入 `requests`、`aiohttp` 等运行时依赖。运行时代码只能使用 Python 标准库和本仓库自带的原生扩展。

## 目录结构

| 路径 | 职责 |
| --- | --- |
| `segpull/downloader.py` | 单文件下载核心：探测、分段、worker、重试、刷新链接、合并、校验 |
| `segpull/manager.py` | 多文件并发下载，失败隔离，批量进度包装 |
| `segpull/config.py` | `DownloadConfig`、配置文件/环境变量/显式参数三层覆盖 |
| `segpull/net.py` | URL/文件名处理、HTTP 探测、请求头、Range 解析 |
| `segpull/state.py` | `.segpull-state.json` 读写、`.part-N` 路径与清理 |
| `segpull/progress.py` | `ProgressInfo`、线程进度快照、控制台渲染 |
| `segpull/cli.py` | `segpull` 命令行入口 |
| `segpull/_backend.py` | 原生/回退后端选择层 |
| `segpull/_native.pyi` | C++ 扩展的公开类型契约 |
| `native/segpull_native.cpp` | `Thread` 包装与 `run_parallel` 原生池 |
| `setup.py` | 可选扩展构建；失败时降级而不是让安装失败 |
| `tests/test_segpull.py` | 本地 HTTP 服务器端到端测试与 CLI 测试 |
| `tests/test_units.py` | 纯单元测试（解析、配置、状态、进度、后端边界） |

## 常用命令

```powershell
# 运行全部测试（原生扩展存在时自动使用原生后端）
& 'C:\Program Files\Python311\python.exe' -m unittest discover -s tests -v

# 单个测试
& 'C:\Program Files\Python311\python.exe' -m unittest tests.test_segpull.TestCli.test_cli_batch_concurrency_stress -v

# 就地构建原生扩展（Windows + MinGW）
& 'C:\Program Files\Python311\python.exe' setup.py build_ext --inplace --force

# 检查导入的是哪个后端
& 'C:\Program Files\Python311\python.exe' -c "import segpull; print(segpull.backend_name, segpull.HAS_NATIVE, segpull.backend_info())"

# CLI
& 'C:\Program Files\Python311\python.exe' -m segpull.cli --help

# 构建 wheel / 检查打包内容
& 'C:\Program Files\Python311\python.exe' -m build
```

## PyPI 发布

- PyPI 项目：<https://pypi.org/project/segpull/>
- 安装/升级：`pip install segpull`、`pip install --upgrade segpull`
- 发布方式：GitHub Actions **Trusted Publishing（OIDC）**，不需要长期 API token。
- PyPI 发布者配置：仓库 `13335637282/segpull`，工作流 `release.yml`，environment 为“任意”（不要求环境名）。仓库从 `fastdownloader` 更名后，需要同步更新 PyPI 的 Trusted Publisher 配置，否则下次 tag 发布会因 OIDC 发布者不匹配失败。
- 发布记录：

| 版本 | 渠道 | 说明 |
| --- | --- | --- |
| `0.2.4` | PyPI / GitHub Release | 限制 Python `<3.15`，避免 3.15 alpha 依赖不兼容；当前版本 |
| `0.2.3` | PyPI / GitHub Release | 批量总限速、低速检测、可选 HTTP/2 附属模块 |
| `0.2.2` | PyPI / GitHub Release | 错误码、`on_error` 回调、按分钟重试限制 |
| `0.2.1` | PyPI / GitHub Release | 首个由 OIDC 自动发布的版本 |
| `0.2.0` | PyPI / GitHub Release | 首个 PyPI 版本，手动上传 |
| `0.1.0` | GitHub Release | 首个 C++ wheel，仅 GitHub |

发布步骤：

1. 同步版本号：`pyproject.toml`、`segpull/__init__.py`、`segpull/config.py` 的 `user_agent`、`segpull.example.toml`、`native/segpull_native.cpp` 的模块 `__version__`。
2. 原生后端完整测试通过；隐藏 `.pyd`/`.so` 后回退测试通过。
3. `python -m build` 构建 wheel + sdist，确认 wheel 含 `.pyd`。
4. 提交并推送 `main`，创建并推送 `vX.Y.Z` tag。
5. `.github/workflows/release.yml` 自动创建 GitHub Release，并通过 OIDC 发布到 PyPI。

不要把 PyPI token、`dist/`、`build/`、`.pyd`/`.so` 提交到仓库。

### 强制验证纯 Python 回退

临时移走已编译扩展，跑完整测试后必须移回：

```powershell
$disabled = Join-Path (Get-Location) 'native\_disabled'
New-Item -ItemType Directory -Force -Path $disabled | Out-Null
$pyds = Get-ChildItem segpull\_native*.pyd
try {
    foreach ($p in $pyds) { Move-Item -Force $p.FullName (Join-Path $disabled $p.Name) }
    & 'C:\Program Files\Python311\python.exe' -m unittest discover -s tests
} finally {
    foreach ($p in Get-ChildItem $disabled) {
        Move-Item -Force $p.FullName (Join-Path (Get-Location) ('segpull\' + $p.Name))
    }
    Remove-Item -Force $disabled -ErrorAction SilentlyContinue
}
```

Linux/macOS 上对应地把 `segpull/_native*.so` 移出后再测试。

## 原生后端约定

修改 `native/segpull_native.cpp` 时必须同步：

1. 更新 `segpull/_native.pyi` 的签名和文档字符串。
2. 确认 `segpull/_backend.py` 的纯 Python 路径提供相同语义。
3. 重新构建 `.pyd` / `.so`，分别跑原生和回退两套测试。
4. 不要把 `.pyd`、`.so`、`build/` 提交到 git。

实现注意：

- 回调 Python 代码前必须持有 GIL；等待/join 时释放 GIL。
- `Thread.join()` 不能持有 GIL 等待 worker，否则会和 worker 回调死锁。
- 原生线程的 `ident` 是 OS 线程标识，不是 Python `threading` 的 ident。
- `run_parallel` 必须保持输入顺序返回结果，并传播第一个 Python 异常。
- `setup.py` 的构建失败路径必须返回成功并打印警告，保证 `pip install .` 不会因缺少编译器失败。

## 下载语义不变量

- 分片编号从 1 开始：`{filename}.part-1`、`{filename}.part-2`。
- 状态文件：`{filename}.segpull-state.json`，必须原子写入。
- 默认分片目录：`dest.parent/.{filename}.parts/`。
- 合并先写 `.{filename}.segpull.tmp`，边合并边哈希，用 `os.replace` 原子替换目标。
- 成功后默认清理分片和状态；失败默认保留分片以便续传。
- 校验失败不得留下完整目标文件，也不得保留声称“完成”的状态。
- 不支持 Range 或分段失败时回退到单流；不能把多个分片写入同一偏移。
- 关闭/取消时必须让 worker 在有限时间内退出并保存可续传状态。

## 测试约定

- 使用 `unittest`，不要引入 pytest 作为运行前提。
- 端到端测试启动本地 `ThreadingHTTPServer`，不要访问公网。
- 新增下载行为时优先加端到端测试；纯解析/配置逻辑放 `test_units.py`。
- 压力测试要避免依赖固定耗时阈值；用事件、计数和宽松上限。
- 原生专属测试用 `@unittest.skipUnless(HAS_NATIVE, ...)`，保证回退环境也能跑。
- 新增 CLI 参数时同时覆盖：单文件、批量、`--json`、失败退出码。
- 当前基线：原生 84 个测试通过；回退环境 84 个通过、2 个原生压力测试跳过。

## 代码风格

- 所有函数参数、返回值和模块级变量都要类型注解；公开 API 必须有 docstring。
- 所有带参数的函数必须写 `Args:`，逐个参数标注类型、默认值和作用，并用中英双语说明（`中文。English: ...`）。
- 使用 `from __future__ import annotations`。
- 异常继承 `SegpullError`，可重试错误要明确标记。
- 日志使用 `segpull.logging_utils.get_logger(__name__)`，不要 `print` 调试输出。
- 不修改用户的 `sys.path`、全局日志配置或环境变量。
- 跨平台路径一律用 `pathlib.Path`；Windows 文件名做保留名和非法字符清理。

## 提交前检查

1. `python -m compileall -q segpull tests`。
2. 原生后端完整测试通过。
3. 隐藏 `.pyd`/`.so` 后回退测试通过。
4. `git status` 不包含构建产物、日志、缓存、`.idea/`。
5. README/AGENTS 中涉及行为的描述与实际一致。
