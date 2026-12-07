# segpull

一个**零运行时依赖**（仅标准库）、面向大文件的多线程 HTTP 下载库。

支持多线程分片、断点续传、超时/卡顿自动重试、过期链接刷新、限速、校验、批量并发、分片落盘、进度回调、日志、配置文件与环境变量。

- Python 3.11–3.14（暂不支持 3.15 alpha；其 `anyio` / `pydantic_core` 生态尚不兼容）
- Windows / Linux / macOS
- 纯 Python 回退只依赖 `urllib`、`hashlib`、`threading` 等标准库
- 可选 C++17 后端把线程创建与 worker 调度交给原生代码；无编译器时自动降级

## 安装

从 PyPI 安装（当前版本 `0.2.4`）：

```bash
pip install segpull
# 升级
pip install --upgrade segpull
```

从源码安装或开发：

```bash
pip install .
# 开发模式
pip install -e .[dev]
```

PyPI 项目页：<https://pypi.org/project/segpull/>

安装时会**尝试**编译可选的 C++ 扩展。没有 C++ 编译器、编译失败或平台不支持时，安装不会失败，运行时会自动使用纯 Python 线程后端。

安装后提供 `segpull` 命令行。

## C++ 后端与纯 Python 回退

多线程的“线程创建 + worker 调度”位于 `native/segpull_native.cpp`，通过 CPython C API 暴露 `Thread` 和 `run_parallel`。Python 侧保留了完全等价的回退实现：

| 层 | 原生可用 | 原生不可用 |
| --- | --- | --- |
| 线程对象 | C++ `Thread`（`std::thread` 包装） | `threading.Thread` |
| 批量任务 | C++ `run_parallel` 原生池 | `ThreadPoolExecutor.map` |
| 下载/续传/校验/合并 | Python | Python（完全一致） |

`segpull/_native.pyi`、`segpull/_backend.pyi` 为原生接口和选择层提供类型注解。构建失败不会影响 `pip install`：`setup.py` 的 `OptionalBuildExt` 会捕获编译/链接错误并打印警告；导入阶段任何加载失败也会回退。

```python
import segpull

print(segpull.backend_name)      # "cpp" 或 "python"
print(segpull.HAS_NATIVE)        # True/False
print(segpull.backend_info())    # {"backend": ..., "native": ..., "error": ...}
```

Linux/macOS 可用系统编译器；Windows 下如果存在 MinGW `g++` 会自动使用 `mingw32`，否则尝试默认 MSVC。强制使用纯 Python 后端只需不构建扩展（例如从源码目录直接运行且不存在 `.pyd`）。

### 原生构建与排错

```bash
# 就地构建，便于从源码目录直接测试
python setup.py build_ext --inplace --force

# 查看当前后端及加载失败原因
python -c "import segpull; print(segpull.backend_name, segpull.HAS_NATIVE); print(segpull.backend_info())"
```

Windows 下若同时安装了 MSVC 和 MinGW，`OptionalBuildExt` 会优先选择可用的 MSVC；没有 `cl.exe` 时自动切到 `g++`（`mingw32`）。构建失败只会打印警告，`pip install .` 仍然成功。若原生扩展存在但加载失败，`backend_info()["error"]` 会保留原因，运行时会使用回退后端。

## 可选 HTTP/2 附属模块

核心库不依赖 `httpx`。需要 HTTP/2 多路复用时，安装附属 extra：

```powershell
pip install "segpull[http2]"
```

```python
from segpull.http2 import HAS_H2, download_http2

result = download_http2(
    "https://example.com/large.iso",
    "downloads/large.iso",
    config=DownloadConfig(threads=8, chunk_size=4 * 1024 * 1024),
)
print(result.path, result.size, result.final_url)
```

`segpull.http2` 使用 `httpx.Client(http2=True)`，服务端不支持 HTTP/2 时自动退回 HTTP/1.1；Range 仍按分片下载，分片、限速和校验逻辑与核心一致。没有安装 `httpx[http2]` 时，直接 `import segpull` 不受影响，只有导入该模块会给出安装提示。HTTP/2 模块目前不维护跨进程状态文件，需要完整断点续传时请使用核心 `Downloader`。

## 项目结构

```text
segpull/                  Python 包（下载、配置、状态、进度、CLI、后端选择）
native/segpull_native.cpp 可选 C++17 线程内核
tests/                  本地 HTTP 端到端测试 + 纯单元测试
examples/               单文件与批量示例
```

开发、构建、测试和原生后端约定见 [AGENTS.md](AGENTS.md)。

## 快速开始

```python
from segpull import download

result = download(
    "https://example.com/big.iso",
    "downloads/",              # 目录（以 / 结尾或已存在）或完整文件路径
    threads=8,
    chunk_size="4M",
    expected_hash="<sha256>",  # 可选
)
print(result.path, result.size, result.elapsed, result.checksum)
```

`download()` 返回 `DownloadResult`：

| 字段 | 说明 |
| --- | --- |
| `url` / `path` | 原始 URL / 最终文件路径 |
| `size` | 字节数 |
| `elapsed` | 耗时（秒） |
| `retries` | 重试次数 |
| `skipped` | 是否因目标文件已完整而跳过 |
| `checksum` / `hash_type` | 校验值 |
| `threads` | 实际使用的线程数 |
| `final_url` / `redirects` | 重定向后的最终 URL / 重定向链 |
| `success` / `error` | 是否成功 / 失败原因 |

失败时默认抛出 `SegpullError` 子类；批量模式默认把失败保存在结果里。旧名 `FastDLError` 仍作为同一基类的兼容别名导出。

## 案例：自动安装 Stockfish

下面这段来自一个真实的 Stockfish 启动器：程序启动时先找本地引擎，找不到就下载官方压缩包、校验/断点续传、解压并返回可执行文件。完整脚本约 250 行，这里只保留与 `segpull` 相关的部分。

```python
from pathlib import Path
from rich.progress import (
    BarColumn, DownloadColumn, Progress, TaskProgressColumn,
    TextColumn, TimeRemainingColumn, TransferSpeedColumn,
)
from segpull import DownloadConfig, ProgressInfo, SegpullError, download

URL = (
    "https://github.com/official-stockfish/Stockfish/releases/download/"
    "sf_18/stockfish-windows-x86-64-avx2.zip"
)
target = Path("engines")
archive = target / "stockfish_download.zip"

config = DownloadConfig(
    threads=8,
    verify_tls=True,       # 默认开启证书校验
    resume=True,           # 断点续传
    delete_parts=True,     # 合并成功后删除 .part-N
    timeout_ms=60_000,     # 慢网络下不要太激进
    max_retries=0,          # 不限总次数，交给每分钟上限控制
    retry_limit_per_minute=30,
    retry_backoff=1.0,
    retry_backoff_max=30.0,
    log_console=False,     # 交给 rich 显示进度
)

with Progress(
    TextColumn("{task.description}"), BarColumn(), TaskProgressColumn(),
    DownloadColumn(), TransferSpeedColumn(), TimeRemainingColumn(),
) as progress:
    task = progress.add_task("stockfish", total=None)

    def on_progress(info: ProgressInfo) -> None:
        progress.update(
            task,
            completed=info.downloaded,
            total=info.total or None,
            description=info.filename or "stockfish",
        )

    def report_error(error: SegpullError) -> bool:
        # 默认策略是抛出；这里只打印结构化信息，然后返回 False 继续抛出。
        print(f"[{error.code}] {error.message}")
        print(f"  处理建议：{error.hint}")
        return False

    result = download(
        URL,
        archive,
        config=config,
        progress=on_progress,
        on_error=report_error,
    )
    progress.update(task, total=result.size, completed=result.size)

# 解压时拒绝 ../ 路径穿越；示例中只接受 .zip/.tar
safe_extract(archive, target)
exe = find_stockfish_binary(target)
archive.unlink(missing_ok=True)
print("Stockfish ready:", exe)
```

这个案例覆盖了几个实际集成点：

- **先探测再下载**：`download()` 会先发 HEAD/`Range: bytes=0-0`，得到文件大小和是否支持分段；不支持 Range 时自动回退单流。
- **分片落盘**：分片写到 `engines/.stockfish_download.zip.parts/stockfish_download.zip.part-1`、`.part-2`……不会把 77 MB 全部读进内存；中断后重跑会从已有分片续传。
- **进度与日志分离**：`log_console=False` 避免日志和 rich 进度条互相覆盖；回调里只做 UI 更新。
- **结构化错误**：`on_error` 收到带稳定错误码和建议的 `SegpullError`；返回 `False` 继续抛出，返回 `True` 或 `DownloadResult` 则交给调用方处理。启动器可据此提示“磁盘不足”或“分片目录被占用”。
- **慢网络参数**：默认 `timeout_ms=3000` 适合正常网络；这个案例把单次读超时放宽到 60 秒，并取消绝对重试次数上限，改用 `retry_limit_per_minute=30` 的滑动窗口限速，长时间慢速下载不会因为“总重试次数用完”而失败。
- **安全解压**：不要直接 `extractall()` 下载来的压缩包；案例会检查每个成员解析后的路径是否仍在目标目录内，并拒绝 tar 软链接。
- **旧 Python 的 TLS 兼容**：Python 3.11.0 自带的 OpenSSL 对 GitHub 新证书链可能报 `Missing Subject Key Identifier`。案例先用 `verify_tls=True`，只在确认是证书链兼容问题后显式降级并打印警告；生产环境应优先升级 Python，而不是长期关闭校验。

## 批量并发下载

```python
from segpull import DownloadManager, ConsoleProgress

urls = [
    "https://example.com/a.bin",
    "https://example.com/b.bin",
    "https://example.com/c.bin",
]

manager = DownloadManager(concurrency=3)   # 同时下载 3 个文件
results = manager.download_all(
    urls,
    dest="downloads/",
    threads=4,                             # 每个文件 4 个分片线程
    progress=ConsoleProgress(),
    raise_on_error=False,                  # True 时首个失败向上抛出
)
for item in results:
    print(item.url, item.success, item.error)
```

`download_many(urls, concurrency=3, ...)` 是等价的快捷函数。

## 断点续传与分片

下载过程中的数据先写入 part 目录，默认是目标文件旁边的隐藏目录：

```text
downloads/
├── big.iso
└── .big.iso.parts/
    ├── big.iso.part-1
    ├── big.iso.part-2
    ├── big.iso.part-3
    └── big.iso.segpull-state.json
```

- 分片编号从 **1** 开始：`{Filename}.part-1`、`{Filename}.part-2`……
- 断点信息（URL、ETag、Last-Modified、文件大小、分片布局、各分片进度）持久化到 `{Filename}.segpull-state.json`。
- 再次下载同一目标时自动读取状态，只补缺失字节。
- 全部完成后合并为完整文件，边合并边计算哈希，校验通过后原子替换目标文件。
- 默认成功后删除 part 文件和状态文件；`delete_parts=False` 可保留。
- 失败时默认保留分片，便于下次续传（`keep_parts_on_error=False` 可改为失败即清理）。
- 若服务器不支持 `Range`，自动退化为单流下载。

自定义分片目录：

```python
download(url, "downloads/big.iso", part_dir="cache/parts")
```

## 线程模式

```python
# 固定线程数
download(url, threads=16, thread_mode="fixed")

# 动态线程：从 min_threads 开始，按吞吐量自动增减，最多 max_threads
download(url, thread_mode="dynamic", min_threads=2, max_threads=16)

# 自定义规则：函数接收 ThreadContext，返回线程数
def rule(ctx):
    if ctx.total_size and ctx.total_size > 500 * 1024**2:
        return 12
    return 4

download(url, thread_mode="custom", thread_rule=rule)
```

`ThreadContext` 包含 `url`、`filename`、`total_size`、`supports_ranges`、`config`。

## 超时、重试与过期链接

- `timeout_ms`：连接/读取超时，默认 **3000 ms**。分片读取超时后自动重试，并从已落盘的字节处续传。
- `max_retries`：单个分片的**绝对总重试上限**，默认 5；设为 `0` 表示不限总次数。
- `retry_limit_per_minute`：**滑动 60 秒窗口**内的单分片重试上限，默认 30；设为 `0` 表示不限速率。大文件 + 不稳定网络建议把 `max_retries=0`，用每分钟上限控制，避免“重试几次就彻底失败”：
  `DownloadConfig(max_retries=0, retry_limit_per_minute=30, timeout_ms=60_000)`。
- 每次重试会检查时间窗口；窗口内超限抛 `RetryLimitExceeded`，不会无限刷请求。`retry_backoff` / `retry_backoff_max` / `retry_jitter` 负责指数退避，默认 0.5s 起、上限 30s、20% 抖动。
- 429/5xx、超时、连接重置等可重试错误会自动重试。
- 401/403/410 视为签名链接可能过期；配置 `url_refresher` 后，会先刷新 URL 再重新探测并续传：

```python
def refresh(old_url: str) -> str:
    return api.create_signed_url(key)

download(
    signed_url,
    "downloads/archive.zip",
    url_refresher=refresh,
)
```

## 错误码与自定义错误处理

默认行为是抛出 `SegpullError` 子类，异常对象带 `code`、`message`、`hint` 和 `details`；`str(error)` 会同时显示错误码和处理建议，`error.to_dict()` 可直接写入日志或 API 响应。

| 场景 | 错误码 | 默认处理建议 |
| --- | --- | --- |
| parts 目录被文件占用 | `SEGPULL_PARTS_DIR_OCCUPIED` | 关闭占用程序，或换 `part_dir` |
| parts 目录创建失败 | `SEGPULL_PARTS_DIR_CREATE_FAILED` | 检查权限、父目录和杀毒软件 |
| 剩余空间不足 | `SEGPULL_DISK_SPACE_INSUFFICIENT` | 清理磁盘或换目录；分片可续传 |
| 校验失败 | `SEGPULL_CHECKSUM_MISMATCH` | 核对 `expected_hash`/`hash_type` 后重下 |
| 网络超时 | `SEGPULL_NETWORK_TIMEOUT` | 调大 `timeout_ms`，降低线程数 |
| 限速配置非法 | `SEGPULL_INVALID_RATE_LIMIT` | 使用正整数或 `"2M"`；0 表示不限速 |

```python
from segpull import DownloadResult, ErrorCode, SegpullError, download

def handle_error(error: SegpullError) -> bool:
    print(error.code, error.message, error.hint)
    if error.code == ErrorCode.PARTS_DIR_OCCUPIED:
        notify_user("请关闭占用分片目录的程序")
    return False  # False/None：继续抛出；True 或 DownloadResult：由调用方接管

try:
    download(url, "downloads/big.bin", on_error=handle_error)
except SegpullError as exc:
    print("下载失败", exc.code, exc.to_dict()["details"])
```

`on_error` 也可以放在 `DownloadConfig` 里作为默认策略；单次 `download(..., on_error=...)` 优先。批量下载时每个任务独立回调，`on_error` 返回 `True` 会生成一个带 `error` 的失败 `DownloadResult`，不会中断其他文件。

## 卡顿、重分配与自定义策略

`_stream_body` 用 `stall_timeout_ms` 作为单次 socket 读取超时；超时后会刷新链接并从分片已落盘位置续传。`refresh_timeout_ms` 单独控制刷新探测的超时：

```python
download(
    url,
    "downloads/big.bin",
    timeout_ms=3000,
    stall_timeout_ms=15000,   # 15s 没有新字节就认为卡顿
    refresh_timeout_ms=5000,  # 刷新签名链接的探测超时
    reassign_at=0.6,          # 进度到 60% 时自动重分配剩余任务
    reassign_func=my_strategy,
)

# 下载过程中从另一个线程手动触发
downloader = Downloader(config)
downloader.reassign()
print(downloader.detail())    # 分片、重试次数、重定向链、续传字节
```

`reassign_func` 接收 `ReassignContext`（`url/filename/total_size/downloaded/fraction/threads/reason/config`），返回目标线程数或 `None` 保持当前值。`segment_scheduler(size, chunk_size, max_segments)` 可返回自定义 `(start, end)` 列表，用来替换默认分片规划。两者都有异常保护，出错时回退到默认行为。

## 插件式扩展

把 `.py` 文件放进 `~/.segpull/plugins/`、`SEGPULL_PLUGINS` 指定目录或当前目录的 `.segpull/plugins/`，即可注册策略、调度器和 UI 面板：

```python
# ~/.segpull/plugins/night_mode.py
from segpull import Panel

def strategy(ctx):
    return 4 if ctx.reason == "manual" else ctx.threads

def scheduler(size, chunk, maximum):
    return [(0, size - 1)]

def register(registry):
    registry.register_strategy("steady", strategy)
    registry.register_scheduler("whole", scheduler)
    registry.register_panel(Panel("night", "夜间下载", ("speed", "eta")))
```

`segpull.PluginRegistry`、`load_plugins()` 可用于自定义加载。插件在本地 Python 进程中执行，**没有沙箱**，只加载你信任的文件。Web/Qt UI 通过 `/api/plugins` 读取注册表，策略和调度器可直接在表单中选择。

## 限速、chunk_size 与校验

```python
download(
    url,
    "downloads/big.bin",
    rate_limit="2M",          # 字节/秒，也接受 524288 这样的整数
    chunk_size="8M",          # 每个分片大小
    max_segments=2048,        # 分片数上限，自动放大 chunk_size
    hash_type="sha256",
    expected_hash="...",
    verify=True,              # 无 expected_hash 时也计算并返回哈希
)
```

`parse_size` 支持 `1024`、`"512K"`、`"4M"`、`"1.5GiB"`；K/KB/KiB 均按 1024 计算。

`rate_limit` 是**共享总带宽**：单文件下载时它表示该文件的上限；`download_many` / CLI 批量下载时，同一批任务共用一个令牌桶，因此 `--rate-limit 2M` 表示整批合计约 2 MiB/s，而不是每个文件各 2 MiB/s。

### 低速检测

除了单次读超时，还可以设置“持续低于某个速度就判定为卡死”：

```python
download(
    url,
    "downloads/big.bin",
    timeout_ms=60_000,       # 单次 socket 读超时
    low_speed_limit="10K",   # 低于 10 KiB/s
    low_speed_time=30,       # 持续 30 秒
    max_retries=0,           # 不限制总次数
    retry_limit_per_minute=20,
)
```

`low_speed_limit=0` 关闭低速检测。触发后按普通网络错误处理：退避、重试、必要时刷新链接并从分片断点续传，不会把“慢”误判成“文件损坏”。

CLI 对应参数为 `--low-speed-limit` 和 `--low-speed-time`；批量下载时 `--rate-limit` 同样是整批共享。

## 进度回调

```python
from segpull import download, format_bytes, format_speed

def on_progress(info):
    print(
        f"\r{info.filename} {info.percent:5.1f}% "
        f"{format_bytes(info.downloaded)}/{format_bytes(info.total)} "
        f"{format_speed(info.speed)} threads={info.threads}",
        end="",
    )

download(url, "downloads/", progress=on_progress)
```

`ProgressInfo` 常用字段：`status`、`downloaded`、`total`、`speed`、`eta`、`threads`、`retries`、`elapsed`、`fraction`、`percent`、`error`。状态包括 `starting`、`probing`、`downloading`、`retrying`、`merging`、`verifying`、`completed`、`skipped`、`cancelled`、`error`。

回调可能来自下载线程，应保持轻量、线程安全；默认约每 0.1 秒触发一次。

## 读取每个线程的进度

`Downloader.thread_progress()` 可以在下载进行时从**另一个线程**读取每个 worker 的实时状态；它只读取计数器，不会等待网络 I/O，也不会打断下载：

```python
import threading
import time

from segpull import Downloader

downloader = Downloader()
worker = threading.Thread(
    target=downloader.download,
    args=(url, "downloads/big.iso"),
    kwargs={"threads": 8},
)
worker.start()

while worker.is_alive():
    snapshot = downloader.thread_progress()
    print(f"\r总进度 {snapshot.percent or 0:5.1f}%  {snapshot.active_threads} 个线程活跃", end="")
    for item in snapshot.threads:
        print(
            f"\n  {item.name} segment={item.segment} "
            f"status={item.status} "
            f"{item.percent if item.percent is not None else 0:5.1f}% "
            f"{item.downloaded}/{item.total}",
            end="",
        )
    time.sleep(0.2)

worker.join()
```

单个线程的对象是 `ThreadProgress`，字段包括：

- `thread_id` / `name`：线程标识和名称。
- `status`：`downloading`、`retrying`、`waiting`、`finished`、`error`、`cancelled`。
- `segment` / `start` / `end`：当前分片编号和字节范围（绝对偏移）。
- `downloaded` / `total` / `percent`：**当前分片**的进度。
- `bytes_done` / `segments_done`：该线程累计完成的字节数和分片数。
- `speed`：两次读取之间的线程速度估算；第一次读取为 0。
- `error`：线程失败时的异常文本。

`ThreadProgressSnapshot` 是整个下载的快照，包含 `status`、`downloaded`、`total`、`percent`、`speed`、`elapsed`、`active_threads` 和 `threads` 列表；`snapshot.as_dict()` 可直接序列化为 JSON。

- 下载开始前调用返回 `status="idle"` 的空快照。
- 下载结束后保留最后一次快照，便于查看各线程最终状态。
- 不要在调用 `download()` 的同一个线程里轮询（会阻塞）；用上面的工作线程或 `progress` 回调。

取消下载：

```python
import threading
from segpull import DownloadConfig, Downloader

cancel = threading.Event()
downloader = Downloader(DownloadConfig(cancel_event=cancel))
# 另一个线程里：cancel.set()
downloader.download(url, "downloads/big.bin")
```

取消后分片和状态保留，下次调用同一目标会自动续传。

## 配置文件与环境变量

优先级：**显式参数 > 环境变量 > 配置文件 > 默认值**。

默认会依次查找：

1. `SEGPULL_CONFIG` 指定的文件
2. `./segpull.toml`
3. `./segpull.json`
4. `~/.config/segpull/config.toml`
5. `%APPDATA%/segpull/config.toml`

TOML 可写根级字段，也可放在 `[segpull]` 或 `[tool.segpull]` 下：

```toml
[segpull]
download_dir = "downloads"
part_dir = "cache/parts"
threads = 8
thread_mode = "dynamic"
min_threads = 2
max_threads = 16
chunk_size = "4M"
max_segments = 2048
timeout_ms = 3000
max_retries = 5
retry_limit_per_minute = 30
retry_backoff = 0.5
retry_backoff_max = 30
retry_jitter = 0.2
rate_limit = "2M"
hash_type = "sha256"
verify = true
resume = true
delete_parts = true
log_file = "logs/segpull.log"
log_level = "INFO"
log_console = true
```

```python
from segpull import DownloadConfig

cfg = DownloadConfig.load("my-segpull.toml")        # 读文件 + 环境变量
cfg = DownloadConfig.load(threads=16, rate_limit=None)  # 再覆盖
```

常用环境变量：

| 变量 | 对应字段 |
| --- | --- |
| `SEGPULL_DOWNLOAD_DIR` | 保存目录 |
| `SEGPULL_PART_DIR` | 分片目录 |
| `SEGPULL_THREADS` | 分片线程数 |
| `SEGPULL_THREAD_MODE` | `fixed` / `dynamic` / `custom` |
| `SEGPULL_MIN_THREADS` / `SEGPULL_MAX_THREADS` | 动态线程边界 |
| `SEGPULL_CHUNK_SIZE` | 分片大小 |
| `SEGPULL_READ_SIZE` | 单次读取大小 |
| `SEGPULL_MAX_SEGMENTS` | 分片数上限 |
| `SEGPULL_TIMEOUT_MS` | 超时毫秒 |
| `SEGPULL_MAX_RETRIES` | 重试绝对上限（0=不限） |
| `SEGPULL_RETRY_LIMIT_PER_MINUTE` | 每分钟重试上限（0=不限） |
| `SEGPULL_RETRY_BACKOFF` / `SEGPULL_RETRY_BACKOFF_MAX` / `SEGPULL_RETRY_JITTER` | 退避 |
| `SEGPULL_RATE_LIMIT` | 限速（字节/秒） |
| `SEGPULL_HASH_TYPE` / `SEGPULL_EXPECTED_HASH` | 校验 |
| `SEGPULL_VERIFY` / `SEGPULL_RESUME` / `SEGPULL_DELETE_PARTS` | 开关 |
| `SEGPULL_OVERWRITE` / `SEGPULL_SKIP_EXISTING` / `SEGPULL_KEEP_PARTS_ON_ERROR` | 文件生命周期 |
| `SEGPULL_STATE_FLUSH_INTERVAL` / `SEGPULL_REFRESH_INTERVAL` | 状态与链接刷新 |
| `SEGPULL_PROGRESS_INTERVAL` / `SEGPULL_SCALE_INTERVAL` | 进度与动态线程 |
| `SEGPULL_LOG_FILE` / `SEGPULL_LOG_LEVEL` / `SEGPULL_LOG_CONSOLE` | 日志 |
| `SEGPULL_USER_AGENT` / `SEGPULL_PROXY` / `SEGPULL_VERIFY_TLS` | 网络 |
| `SEGPULL_CONFIG` | 指定配置文件 |

布尔值接受 `1/0`、`true/false`、`yes/no`、`on/off`。

## 日志

```python
download(
    url,
    "downloads/",
    log_file="logs/download.log",
    log_level="DEBUG",
    log_console=True,
)
```

文件日志使用 5 MB × 3 的轮转；控制台日志默认开启。日志记录探测、分片规划、续传、重试、链接刷新、合并、校验、完成和失败。

## 命令行

```bash
segpull URL -o downloads/ -t 8 --chunk-size 8M
segpull URL1 URL2 URL3 -d downloads/ --concurrency 3 --rate-limit 2M
segpull URL --mode dynamic --min-threads 2 --max-threads 16
segpull URL --expected-hash <sha256> --json
segpull URL -t 4 --thread-progress
segpull --help
```

常用参数：`-o/--output`、`-d/--dir`、`-t/--threads`、`--thread-progress`、`--mode`、`--min-threads`、`--max-threads`、`--chunk-size`、`--max-segments`、`--timeout-ms`、`--retries`、`--rate-limit`、`--hash`、`--expected-hash`、`--part-dir`、`--config`、`--concurrency`、`--overwrite`、`--no-verify`、`--no-resume`、`--keep-parts`、`--log-file`、`--log-level`、`--json`、`-q/--quiet`。

`--thread-progress` 只对单文件下载生效，会每 0.5 秒打印一行各 worker 的完成百分比；批量模式请使用 `progress` 回调或 `--json`。

## 文件布局与并发安全

- 完成文件：`dest`（默认 `download_dir/<服务器文件名>`）。
- 分片：`part_dir/<filename>.part-N`，默认 `dest.parent/.<filename>.parts/`。
- 状态：`part_dir/<filename>.segpull-state.json`，原子写入（临时文件 + `fsync` + `os.replace`）。
- 合并临时文件：`dest.parent/.<filename>.segpull.tmp`。
- 不要把同一个目标文件同时交给两个进程下载；单进程内请勿对同一目标并发调用。
- 断点信息与服务器文件大小/ETag/Last-Modified 绑定；源文件变化时会放弃旧分片并重新下载。

## 限制

- 仅支持 HTTP/HTTPS；不支持 FTP、磁力链接等。
- 多线程分片依赖服务器支持 `Range`；不支持时自动单流。
- 不会自动处理登录、Cookie 或复杂鉴权，可通过 `headers` 传入。
- 文件名会做路径穿越和 Windows 保留名清理。
- 代理通过 `proxy=` 传入（HTTP/HTTPS 代理 URL）。

## 测试

```bash
python -m unittest discover -s tests -v
```

测试不依赖 pytest，使用本地 `ThreadingHTTPServer`，覆盖多线程、Range 回退、重定向、校验失败、断点续传、超时重试、过期链接刷新、限速、动态线程、批量隔离、CLI、原生/回退后端等场景。

当前共 **84 个测试**：

- `tests/test_segpull.py`：端到端下载、批量并发、CLI、HTTP/2 附属模块和原生后端测试。
- `tests/test_units.py`：文件名/头解析、配置校验、每分钟重试窗口、状态读写、进度格式化和后端边界测试。
- `tests/test_docstrings.py`：公开函数的参数类型、默认值和中英双语说明契约。

并发压力覆盖：

- 原生 `run_parallel`：200 个任务、16 个 worker，校验返回顺序和并发峰值。
- 原生 `Thread`：64 个线程同时启动、等待、join。
- 批量下载：7 个文件、4 路文件并发、每文件 3 个分片线程，校验每个文件内容和进度索引。
- CLI：7 个 URL、`--concurrency 4`、`--json` 批量输出；以及单文件 8 线程高并发参数。
- 原生专属压力测试在回退环境自动 `skip`。

原生后端与纯 Python 回退必须都验证：

```text
原生：Ran 84 tests ... OK
回退：Ran 84 tests ... OK (skipped=2)
```

Windows 下临时移走 `.pyd`、验证后再移回的命令见 [AGENTS.md](AGENTS.md#强制验证纯-python-回退)。

## 发布记录

| 版本 | 渠道 | 说明 |
| --- | --- | --- |
| `0.2.4` | PyPI / GitHub Release | 限制 Python `<3.15`，避免 3.15 alpha 的依赖不兼容；当前版本 |
| `0.2.3` | PyPI / GitHub Release | 批量总限速、低速检测、可选 HTTP/2 附属模块 |
| `0.2.2` | PyPI / GitHub Release | 错误码、`on_error` 回调、按分钟重试限制 |
| `0.2.1` | PyPI / GitHub Release | 首个由 GitHub Actions Trusted Publishing（OIDC）自动发布的版本 |
| `0.2.0` | PyPI / GitHub Release | 首个 PyPI 版本，手动上传 |
| `0.1.0` | GitHub Release | 首个 C++ wheel，仅 GitHub |

发布由 `v*` tag 触发，流程见 [AGENTS.md](AGENTS.md#pypi-发布)。

## License

MIT
