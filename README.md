# FastDownloader

一个面向 Windows 的**多任务、多线程分片下载器**：大文件直链提速、断点续传、自动校验，并支持在 Chrome / Edge 中右键链接直接调用。

> 实测单个 343.6 MB 的 GitHub Release 附件：单线程约 35 KB/s（预计 2.7 小时），20 线程分片后平均约 725 KB/s，**8 分 13 秒**完成。

## 功能特性

- **多线程 Range 分片**：每任务 4–32 线程可调，突破单连接限速；服务器不支持分片时自动回退单连接。
- **多任务队列**：一次粘贴多个链接；可设置同时下载 1–4 个任务，表格实时显示进度、速度、剩余时间与状态。
- **选择保存文件夹**：统一指定目录，双击任务行直接打开所在文件夹。
- **暂停 / 继续 / 取消 / 删除**：单任务与批量操作；取消后保留已完成分片。
- **真正的断点续传**：以 `.fdownload.json` 记录已完成分片，网络中断、取消或程序退出后重新点「开始/继续」只补缺失分片。
- **抗网络波动**：分片失败自动重试最多 8 次，并在临时签名链接过期时自动重新探测刷新。
- **完整性校验**：下载完成后自动检查文件大小、ZIP 结构并计算 SHA256。
- **浏览器右键接管**：Chrome / Edge 链接右键菜单「用 FastDownloader 多线程下载」，链接自动投递到已运行的窗口并加入队列。
- **浅色高雅界面**：温润象牙白底、雾蓝墨主色与香槟金点缀，卡片式布局、圆角进度条与胶囊状态徽章；自绘浅色标题栏与单一品牌标识、舒适大字号、多尺寸高清任务栏图标。
- **单文件 exe 免安装**：PyInstaller 打包，28 MB，无需安装 Python 或 Qt。

## 界面预览

![FastDownloader 界面](docs/screenshot.png)

## 快速开始

1. 到 [Releases](../../releases/latest) 下载 `FastDownloader.exe`。
2. 双击运行，无需安装。
3. 在「添加下载任务」框中粘贴一个或多个 `http://` / `https://` 链接（每行一个）。
4. 点「选择文件夹…」指定保存位置，点「添加到队列」即可开始。

对照效果：

| 项目 | 说明 |
| --- | --- |
| 同时下载 | 队列中并行运行的任务数（1–4） |
| 每任务线程 | 单个任务使用的分片连接数（4–32） |
| 开始/继续 | 启动等待中/已暂停/失败的任务，自动断点续传 |
| 暂停 / 取消 | 暂停保留队列位置；取消释放并发槽位并保留已下载分片 |
| 清空已结束 | 移除已完成、失败、已取消的任务行 |

## 浏览器右键接管（Chrome / Edge）

安装分两步：

1. 点击程序右上角 **「安装浏览器右键」**：自动生成扩展文件、注册 Chrome / Edge 的 Native Messaging Host，并弹出操作提示。
2. 在浏览器中**加载一次扩展**：
   - 打开 `chrome://extensions` 或 `edge://extensions`
   - 开启「开发者模式」
   - 点击「加载已解压的扩展程序」，选择提示中的扩展文件夹（默认为 `%LOCALAPPDATA%\FastDownloader\extension`）

之后在网页链接上右键，选择 **「用 FastDownloader 多线程下载」**，链接会自动加入已打开的程序窗口，不会弹出新实例。

> 卸载：点击「卸载浏览器右键」清理注册表与扩展文件，再在浏览器扩展管理页删除该扩展即可。

## 命令行版

仓库同时提供轻量命令行下载器 `fast_download.py`：

```bash
python fast_download.py "https://example.com/big.zip" "D:\downloads\big.zip"
# 不带参数时进入交互模式
python fast_download.py
```

特性与 GUI 版一致（20 线程分片、自动重试、大小 / ZIP / SHA256 校验）。

## 从源码构建

需要 Python 3.10+ 与 PyInstaller：

```bash
pip install PySide6 pyinstaller
python fast_download_gui.py            # 直接运行源码版
python -m PyInstaller --noconfirm FastDownloader.spec   # 生成 dist/FastDownloader.exe
```

`FastDownloader.spec` 裁剪了未使用的 Qt 模块（QML / PDF / OpenGL 等），使单文件体积从 46 MB 降到约 28 MB。

## 实现要点

- **分片下载**：先以 `Range: bytes=0-0` 探测 `Content-Range` 获取总长度与分片支持情况；按 2 MB 分片由线程池并发拉取，各线程独立文件句柄按偏移写入，避免互相覆盖。
- **断点续传**：每完成一个分片即更新 `.fdownload.json` 中的已完成索引；重新开始时校验目标文件大小、URL、总长度和分片大小一致后，只下载剩余分片，完成后清理状态文件。
- **浏览器通信**：MV3 扩展通过 `chrome.runtime.sendNativeMessage` 发送 URL；Native Host 为 `FastDownloader.exe --native-host`，按 Chrome 4 字节小端长度前缀协议通过标准输入输出通信；Windows 命名互斥体保证单实例，URL 经 `pending_urls.txt` 投递给主窗口的轮询定时器。
- **线程安全**：所有后台任务通过 Qt 信号（跨线程自动排队）更新界面，不直接操作控件。

## 目录结构

```
FastDownloader/
├── fast_download_gui.py   # GUI + 多任务队列 + 浏览器右键接管（主程序）
├── fast_download.py       # 命令行版下载器
├── FastDownloader.spec    # PyInstaller 打包配置（已裁剪无用 Qt 模块）
├── app_icon.ico           # 程序图标
└── docs/screenshot.png    # 界面截图
```

## 常见问题

- **某些链接探测失败（502 / 连接被重置）**：多为代理或临时网络问题；程序会自动重试 4 次，若仍失败请稍后重试或更换网络。
- **已安装右键但浏览器菜单里没有出现**：确认已在 `chrome://extensions` / `edge://extensions` 加载了解压扩展，并启用了开发者模式；加载扩展后刷新网页再试。
- **下载完成后提示 ZIP 完整性失败**：说明源文件损坏或下载过程中服务端返回了异常数据，可删除文件重新下载。
- **想改默认保存文件夹**：在界面「保存到文件夹」重新选择即可；影响新添加的任务（含浏览器右键投递的任务）。
