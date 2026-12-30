"""FastDownloader —— 多线程下载器（Qt 图形界面 / 多任务队列 / 浏览器右键接管）

功能：
  - 批量添加链接、多任务并发队列、单任务与批量暂停/继续/取消/删除
  - 选择保存文件夹、文件名与线程数可调
  - Range 多线程分片、断点续传、失败重试与签名链接自动刷新
  - 进度/速度/剩余时间实时显示，大小 + ZIP + SHA256 校验
  - Chrome / Edge 链接右键菜单接管（MV3 扩展 + Native Messaging + 单实例投递）
"""

import ctypes
import ctypes.wintypes
import hashlib
import json
import os
import queue
import re
import struct
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import zipfile

from PySide6.QtCore import QEvent, QObject, QTimer, QPoint, Signal, Qt, QPointF, QRectF
from PySide6.QtGui import QColor, QFont, QIcon, QLinearGradient, QPainter, QPen, QTextCursor
from PySide6.QtWidgets import (
    QAbstractItemView, QApplication, QComboBox, QFileDialog, QFrame,
    QGraphicsDropShadowEffect, QHBoxLayout, QHeaderView, QLabel, QLineEdit,
    QMessageBox, QPlainTextEdit, QPushButton, QStyle, QStyledItemDelegate,
    QTableWidget, QTableWidgetItem, QVBoxLayout, QWidget,
)

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
CHUNK = 2 * 1024 * 1024
STATE_SUFFIX = ".fdownload.json"
APP_DIR = os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")), "FastDownloader")
PENDING_FILE = os.path.join(APP_DIR, "pending_urls.txt")
EXT_DIR = os.path.join(APP_DIR, "extension")
HOST_MANIFEST = os.path.join(APP_DIR, "native_host.json")
HOST_NAME = "com.fastdownloader.bridge"
MUTEX_NAME = "Local\\FastDownloaderSingleInstance"
EXT_ID = "khbaejdlciolojcnaleaialpmcgaebgb"
EXT_KEY = ("MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvqqT5+Tr3uWd/ZPnX+4yPvwRe/XHAIGYT"
           "QNDm/WYKeop3YAk5vAJkyN7jMtBJt1NGs0I2hXWmbWeMF6ttoRVvqeFfUas9FUxUBQE13t0MXZdhNx"
           "il5jVB4d56+3LV6whixTV7jtgF4zH9ObdLTUq1nWe9FJakmyEdZ26shddRGVrtUWn9Jw6PB3e/LD9"
           "TeF4YrKJL8yu3inIrPHm0TaFfPc2cuLm7xkDUoBFVvGvJIbx6pZKmXwbItU2zoYe8gIJsmtevBvMH"
           "O60ZUoFUBZ+un16ZjnEgRJS+QKJwdefVpVTQpVofPMOWO74wqi8+5J0P1V3gKYtGqwLD2R4y7m8xQI"
           "DAQAB")
BROWSER_REG_KEYS = [
    r"Software\Google\Chrome\NativeMessagingHosts",
    r"Software\Microsoft\Edge\NativeMessagingHosts",
]


# ----------------------------- 网络与下载引擎 -----------------------------

def http_get(url, headers=None, timeout=90):
    hdr = {"User-Agent": UA}
    if headers:
        hdr.update(headers)
    return urllib.request.urlopen(urllib.request.Request(url, headers=hdr), timeout=timeout)


def guess_name(url, content_disposition):
    if content_disposition:
        m = re.search(r"filename\*=UTF-8''([^;]+)", content_disposition, re.I)
        if m:
            return urllib.parse.unquote(m.group(1))
        m = re.search(r'filename="?([^";]+)"?', content_disposition, re.I)
        if m:
            return os.path.basename(m.group(1).strip())
    name = os.path.basename(urllib.parse.unquote(urllib.parse.urlparse(url).path))
    return name or "download.bin"


def probe(url):
    """返回 (最终链接, 总字节数或None, 是否支持分片, 建议文件名)，带自动重试"""
    last_err = None
    for attempt in range(4):
        try:
            with http_get(url, {"Range": "bytes=0-0"}, timeout=60) as r:
                final_url = r.geturl()
                name = guess_name(final_url, r.headers.get("Content-Disposition", ""))
                m = re.search(r"bytes\s+0-0/(\d+)", r.headers.get("Content-Range", ""))
                if r.status == 206 and m:
                    return final_url, int(m.group(1)), True, name
                length = r.headers.get("Content-Length")
                total = int(length) if length and length.isdigit() else None
                return final_url, total, False, name
        except Exception as e:
            last_err = e
            if attempt < 3:
                time.sleep(1 + attempt)
    raise last_err


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def verify(path, total):
    size = os.path.getsize(path)
    if total is not None and size != total:
        return False, f"大小校验失败：{size} != {total}"
    lines = [f"大小校验通过：{size:,} 字节"]
    if path.lower().endswith(".zip"):
        try:
            with zipfile.ZipFile(path) as z:
                bad = z.testzip()
            if bad is not None:
                return False, f"ZIP 完整性失败：{bad}"
            lines.append("ZIP 完整性校验通过")
        except Exception as e:
            return False, f"ZIP 校验异常：{e}"
    digest = sha256_of(path)
    lines.append(f"SHA256：{digest}")
    return True, "\n".join(lines)


class DownloadTask:
    def __init__(self, url, out, workers=20, on_progress=None, on_log=None, on_done=None):
        self.url = url
        self.out = out
        self.workers = workers
        self.on_progress = on_progress or (lambda *a: None)
        self.on_log = on_log or (lambda *a: None)
        self.on_done = on_done or (lambda *a: None)
        self.pause_event = threading.Event()
        self.pause_event.set()      # set = 运行中
        self.cancel_event = threading.Event()
        self.lock = threading.Lock()
        self.done_bytes = 0
        self.total = None
        self._last_bytes = 0
        self._last_ts = time.time()

    def pause(self):
        self.pause_event.clear()

    def resume(self):
        self.pause_event.set()
        self._last_bytes = self.done_bytes
        self._last_ts = time.time()

    def cancel(self):
        self.cancel_event.set()
        self.pause_event.set()

    def _emit_progress(self):
        now = time.time()
        with self.lock:
            done = self.done_bytes
            total = self.total or 1
        dt = max(now - self._last_ts, 0.05)
        speed = max(0, (done - self._last_bytes) / dt)
        eta = (total - done) / speed if speed > 0 else None
        self._last_bytes, self._last_ts = done, now
        self.on_progress(done, total, speed, eta)

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        try:
            final_url, total, range_ok, name = probe(self.url)
        except Exception as e:
            self.on_done(False, f"无法连接链接：{e}")
            return
        self.total = total
        self.on_log(f"已连接：{name}（{total/1048576:.1f} MB，分片：{'支持' if range_ok else '不支持'}）" if total
                    else f"已连接：{name}（大小未知）")
        if self.cancel_event.is_set():
            self.on_done(False, "已取消")
            return
        if not range_ok or total is None:
            ok, msg = self._single_stream(final_url)
            self.on_done(ok, msg)
            return

        state_path = self.out + STATE_SUFFIX
        done_chunks = set()
        resuming = False
        if os.path.isfile(self.out) and os.path.getsize(self.out) == total and os.path.isfile(state_path):
            try:
                with open(state_path, "r", encoding="utf-8") as f:
                    st = json.load(f)
                if st.get("url") == self.url and st.get("total") == total and st.get("chunk") == CHUNK:
                    done_chunks = set(st.get("done", []))
                    resuming = len(done_chunks) > 0
            except Exception:
                pass
        if not resuming:
            done_chunks = set()
            with open(self.out, "wb") as f:
                f.truncate(total)

        count = (total + CHUNK - 1) // CHUNK
        q = queue.Queue()
        for i in range(count):
            if i not in done_chunks:
                q.put(i)
        self.done_bytes = sum(min(CHUNK, total - i * CHUNK) for i in done_chunks)
        self._last_bytes, self._last_ts = self.done_bytes, time.time()
        self.on_log(("断点续传：已完成 %d/%d 个分片" % (len(done_chunks), count)) if resuming
                    else f"开始下载：{count} 个分片，{self.workers} 线程并发")
        self._emit_progress()

        def save_state():
            with self.lock:
                snapshot = sorted(done_chunks)
            with open(state_path, "w", encoding="utf-8") as f:
                json.dump({"url": self.url, "total": total, "chunk": CHUNK,
                           "done": snapshot}, f)

        def fetch_chunk(idx, url_now):
            start = idx * CHUNK
            end = min(start + CHUNK - 1, total - 1)
            need = end - start + 1
            target = url_now
            for attempt in range(8):
                if self.cancel_event.is_set():
                    return False
                try:
                    with http_get(target, {"Range": f"bytes={start}-{end}"}, timeout=90) as r:
                        data = r.read()
                    if len(data) != need:
                        raise IOError(f"分片长度不符 {len(data)} != {need}")
                    with open(self.out, "r+b") as f:
                        f.seek(start)
                        f.write(data)
                    with self.lock:
                        done_chunks.add(idx)
                        self.done_bytes += need
                    save_state()
                    self._emit_progress()
                    return True
                except Exception as e:
                    if attempt == 7:
                        self.on_log(f"分片 {idx} 失败：{e}")
                        return False
                    time.sleep(min(1 + attempt, 5))
                    try:
                        target = probe(self.url)[0]
                    except Exception:
                        pass
            return False

        failed = threading.Event()
        workers = min(self.workers, max(1, q.qsize()))

        def worker():
            while not self.cancel_event.is_set() and not failed.is_set():
                if not self.pause_event.wait(0.15):
                    continue
                try:
                    idx = q.get_nowait()
                except queue.Empty:
                    break
                if not fetch_chunk(idx, final_url):
                    failed.set()
                    break

        threads = [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        if self.cancel_event.is_set():
            self.on_log("已取消，已完成的分片已保存，再次开始可断点续传")
            self.on_done(False, "已取消（可续传）")
            return
        if failed.is_set():
            self.on_done(False, "下载失败，可点击“开始/继续”尝试续传")
            return
        self._emit_progress()
        try:
            os.remove(state_path)
        except OSError:
            pass
        ok, msg = verify(self.out, total)
        self.on_done(ok, msg)

    def _single_stream(self, final_url):
        try:
            with http_get(final_url) as r, open(self.out, "wb") as f:
                while not self.cancel_event.is_set():
                    self.pause_event.wait(0.1)
                    block = r.read(256 * 1024)
                    if not block:
                        break
                    f.write(block)
                    with self.lock:
                        self.done_bytes += len(block)
                    self._emit_progress()
        except Exception as e:
            return False, f"下载失败：{e}"
        if self.cancel_event.is_set():
            return False, "已取消"
        return verify(self.out, None)


# ----------------------------- 任务队列管理 -----------------------------

class TaskItem:
    def __init__(self, url, out_dir, threads):
        self.id = f"{time.time_ns()}-{threading.get_ident()}"
        self.url = url
        self.out_dir = out_dir
        self.threads = threads
        self.filename = guess_name(url, "")
        self.out = os.path.join(out_dir, self.filename)
        self.total = None
        self.done = 0
        self.speed = 0.0
        self.eta = None
        self.status = "探测中"
        self.error = ""
        self.sha256 = ""
        self.runner = None


class TaskManager(QObject):
    sig_added = Signal(str)
    sig_changed = Signal(str)
    sig_removed = Signal(str)
    sig_log = Signal(str, str)
    sig_done = Signal(str, bool, str)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.tasks = {}
        self.max_concurrent = 2
        self.default_threads = 12
        self._lock = threading.RLock()

    def log(self, msg, tag=""):
        self.sig_log.emit(msg, tag)

    def add(self, url, out_dir, auto_start=True):
        item = TaskItem(url, out_dir, self.default_threads)
        with self._lock:
            self.tasks[item.id] = item
        self.sig_added.emit(item.id)
        self.log(f"添加任务：{url}")
        threading.Thread(target=self._probe_worker, args=(item, auto_start), daemon=True).start()
        return item.id

    def _probe_worker(self, item, auto_start):
        try:
            _, total, range_ok, name = probe(item.url)
            item.filename = name
            item.out = os.path.join(item.out_dir, name)
            item.total = total
            item.status = "等待中" if auto_start else "已暂停"
            self.log(f"探测完成：{name}（{total/1048576:.1f} MB，分片{'支持' if range_ok else '不支持'}）"
                     if total else f"探测完成：{name}（大小未知）")
        except Exception as e:
            item.status = "失败"
            item.error = f"探测失败：{e}"
            self.log(item.error, "err")
        self.sig_changed.emit(item.id)
        if auto_start:
            self._schedule()

    def _schedule(self):
        with self._lock:
            active = sum(1 for t in self.tasks.values()
                         if t.runner is not None and t.status in ("下载中", "已暂停"))
            for item in self.tasks.values():
                if active >= self.max_concurrent:
                    break
                if item.status == "等待中" and item.runner is None:
                    item.status = "下载中"
                    item.error = ""
                    item.runner = DownloadTask(
                        item.url, item.out, workers=item.threads,
                        on_progress=lambda d, tt, s, e, it=item: self._on_progress(it, d, tt, s, e),
                        on_log=lambda m, it=item: self.log(f"[{it.filename}] {m}"),
                        on_done=lambda ok, m, it=item: self._on_done(it, ok, m),
                    )
                    item.runner.start()
                    active += 1
                    self.sig_changed.emit(item.id)

    def _on_progress(self, item, done, total, speed, eta):
        item.done, item.total, item.speed, item.eta = done, total, speed, eta
        if item.status == "下载中" and item.runner and not item.runner.pause_event.is_set():
            item.status = "已暂停"
        elif item.status == "已暂停" and item.runner and item.runner.pause_event.is_set():
            item.status = "下载中"
        self.sig_changed.emit(item.id)

    def _on_done(self, item, ok, msg):
        item.speed, item.eta = 0, None
        if ok:
            item.status = "已完成"
            m = re.search(r"SHA256：([0-9a-f]{64})", msg)
            item.sha256 = m.group(1) if m else ""
            item.done = item.total or item.done
            self.log(f"[{item.filename}] 下载完成 ✓ {msg}", "ok")
            self.sig_done.emit(item.id, True, msg)
        else:
            item.status = "已暂停" if msg == "已取消（可续传）" else "失败"
            item.error = msg
            self.log(f"[{item.filename}] {msg}", "err")
            self.sig_done.emit(item.id, False, msg)
        item.runner = None
        self.sig_changed.emit(item.id)
        self._schedule()

    def pause(self, tid):
        item = self.tasks.get(tid)
        if item and item.runner and item.status == "下载中":
            item.runner.pause()
            item.status = "已暂停"
            self.sig_changed.emit(tid)

    def resume(self, tid):
        item = self.tasks.get(tid)
        if not item:
            return
        if item.runner and item.status == "已暂停":
            item.runner.resume()
            item.status = "下载中"
            self.sig_changed.emit(tid)
        elif item.status in ("等待中", "失败", "已暂停", "已取消"):
            item.status = "等待中"
            item.error = ""
            self.sig_changed.emit(tid)
            self._schedule()

    def cancel(self, tid):
        item = self.tasks.get(tid)
        if not item:
            return
        if item.runner:
            item.runner.cancel()
            item.runner = None
        item.status = "已取消"
        item.speed, item.eta = 0, None
        self.sig_changed.emit(tid)
        self._schedule()

    def remove(self, tid):
        item = self.tasks.get(tid)
        if not item:
            return
        if item.runner:
            item.runner.cancel()
            item.runner = None
        with self._lock:
            self.tasks.pop(tid, None)
        self.sig_removed.emit(tid)
        self._schedule()

    def pause_all(self):
        for tid, item in list(self.tasks.items()):
            if item.runner and item.status == "下载中":
                self.pause(tid)
        self.log("已暂停所有进行中的任务")

    def resume_all(self):
        for tid, item in list(self.tasks.items()):
            if item.status in ("已暂停", "等待中", "失败", "已取消"):
                self.resume(tid)

    def clear_finished(self):
        for tid, item in list(self.tasks.items()):
            if item.status in ("已完成", "失败", "已取消"):
                self.remove(tid)

    def cancel_all(self):
        for tid in list(self.tasks.keys()):
            if self.tasks[tid].status != "已完成":
                self.cancel(tid)


# ----------------------------- 单实例与浏览器右键接管 -----------------------------

def acquire_single_instance():
    """返回 mutex 句柄；若已有实例运行则返回 None"""
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.CreateMutexW(None, False, MUTEX_NAME)
    if not handle:
        return None
    if kernel32.GetLastError() == 183:     # ERROR_ALREADY_EXISTS
        kernel32.CloseHandle(handle)
        return None
    return handle


def submit_url(url):
    """给已运行的实例投递 URL；若没有实例则启动 GUI"""
    if acquire_single_instance() is None:
        os.makedirs(APP_DIR, exist_ok=True)
        with open(PENDING_FILE, "a", encoding="utf-8") as f:
            f.write(url.strip() + "\n")
        return True
    exe = sys.executable if getattr(sys, "frozen", False) else os.path.abspath("FastDownloader.exe")
    if not os.path.isfile(exe):
        return False
    flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    subprocess.Popen([exe, url.strip()], creationflags=flags,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     close_fds=True)
    return True


def native_host_main():
    """Chrome/Edge Native Messaging 协议：stdin 4字节长度 + JSON，stdout 4字节长度 + JSON"""
    # 无控制台（--windowed）打包时 sys.stdout 可能为 None，直接读写文件描述符 0/1
    inp = os.fdopen(0, "rb")
    out = os.fdopen(1, "wb")
    try:
        raw_len = inp.read(4)
        if len(raw_len) != 4:
            return 1
        length = struct.unpack("<I", raw_len)[0]
        payload = inp.read(length)
        data = json.loads(payload.decode("utf-8"))
        url = str(data.get("url", "")).strip()
        ok = url.startswith(("http://", "https://")) and submit_url(url)
        resp = json.dumps({"ok": bool(ok)}).encode("utf-8")
        out.write(struct.pack("<I", len(resp)) + resp)
        out.flush()
        return 0
    except Exception:
        resp = b'{"ok":false}'
        out.write(struct.pack("<I", len(resp)) + resp)
        out.flush()
        return 1


def current_exe_path():
    if getattr(sys, "frozen", False):
        return os.path.abspath(sys.executable)
    exe = os.path.join(os.path.dirname(os.path.abspath(__file__)), "FastDownloader.exe")
    return exe if os.path.isfile(exe) else ""


def install_browser_integration():
    """生成 MV3 扩展、Native Messaging manifest 并注册 Chrome/Edge"""
    exe = current_exe_path()
    if not exe:
        return False, "请先运行打包后的 FastDownloader.exe，再安装浏览器右键接管"
    os.makedirs(EXT_DIR, exist_ok=True)
    manifest = {
        "manifest_version": 3,
        "name": "FastDownloader 右键下载",
        "version": "1.0",
        "description": "在网页链接上右键，使用 FastDownloader 多线程下载",
        "permissions": ["contextMenus", "nativeMessaging"],
        "background": {"service_worker": "background.js"},
        "key": EXT_KEY,
    }
    background_js = """
chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.create({
    id: "fastdownloader-download",
    title: "用 FastDownloader 多线程下载",
    contexts: ["link"]
  });
});
chrome.contextMenus.onClicked.addListener((info) => {
  if (info.menuItemId === "fastdownloader-download" && info.linkUrl) {
    chrome.runtime.sendNativeMessage("%s", { url: info.linkUrl }, () => {
      if (chrome.runtime.lastError) console.error(chrome.runtime.lastError.message);
    });
  }
});
""" % HOST_NAME
    with open(os.path.join(EXT_DIR, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    with open(os.path.join(EXT_DIR, "background.js"), "w", encoding="utf-8") as f:
        f.write(background_js.strip() + "\n")
    with open(HOST_MANIFEST, "w", encoding="utf-8") as f:
        json.dump({
            "name": HOST_NAME,
            "description": "FastDownloader Native Messaging Host",
            "type": "stdio",
            "path": exe,
            "allowed_origins": [f"chrome-extension://{EXT_ID}/"],
        }, f, ensure_ascii=False, indent=2)

    import winreg
    for prefix in BROWSER_REG_KEYS:
        key = winreg.CreateKey(winreg.HKEY_CURRENT_USER, prefix + "\\" + HOST_NAME)
        winreg.SetValueEx(key, "", 0, winreg.REG_SZ, HOST_MANIFEST)
        winreg.CloseKey(key)
    return True, EXT_DIR


def uninstall_browser_integration():
    import winreg, shutil
    for prefix in BROWSER_REG_KEYS:
        try:
            winreg.DeleteKey(winreg.HKEY_CURRENT_USER, prefix + "\\" + HOST_NAME)
        except FileNotFoundError:
            pass
    if os.path.isdir(EXT_DIR):
        shutil.rmtree(EXT_DIR, ignore_errors=True)
    if os.path.isfile(HOST_MANIFEST):
        try:
            os.remove(HOST_MANIFEST)
        except OSError:
            pass
    return True, "已移除 Chrome / Edge 的浏览器右键接管"


def is_browser_integration_installed():
    import winreg
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, BROWSER_REG_KEYS[0] + "\\" + HOST_NAME):
            return True
    except FileNotFoundError:
        return False


# ----------------------------- 浅色高雅视觉主题 -----------------------------

def app_icon():
    """加载随程序打包的多尺寸图标，保证窗口与任务栏显示自定义图标"""
    base = getattr(sys, "_MEIPASS", os.path.dirname(os.path.abspath(__file__)))
    path = os.path.join(base, "app_icon.ico")
    return QIcon(path) if os.path.isfile(path) else QIcon()


PALETTE = {
    "bg": "#F6F4F0",           # 温润象牙白
    "card": "#FFFFFF",
    "line": "#E5E0D7",
    "line_soft": "#F0ECE5",
    "row_alt": "#FBFAF8",
    "ink": "#2C3035",
    "ink_soft": "#7B7770",
    "ink_faint": "#A7A199",
    "accent": "#3E5A6B",       # 雾蓝墨
    "accent_hover": "#324B59",
    "accent_light": "#6F8B9B",
    "accent_pale": "#ECF1F4",
    "gold": "#B49361",         # 香槟金
    "track": "#EAE6DF",
    "ok": "#4B7A63", "ok_bg": "#EAF3EE",
    "warn": "#A67C52", "warn_bg": "#F8F0E6",
    "err": "#A85A5A", "err_bg": "#F9ECEC",
    "wait": "#6F7480", "wait_bg": "#F0F1F3",
}

STATUS_COLORS = {
    "下载中": (PALETTE["accent_pale"], PALETTE["accent"]),
    "已完成": (PALETTE["ok_bg"], PALETTE["ok"]),
    "已暂停": (PALETTE["warn_bg"], PALETTE["warn"]),
    "等待中": (PALETTE["wait_bg"], PALETTE["wait"]),
    "探测中": (PALETTE["wait_bg"], PALETTE["wait"]),
    "失败": (PALETTE["err_bg"], PALETTE["err"]),
    "已取消": (PALETTE["wait_bg"], PALETTE["ink_faint"]),
}

STYLE_SHEET = f"""
    QWidget {{ background: {PALETTE['bg']}; color: {PALETTE['ink']}; font-size: 12px; }}
    QFrame#shell {{ background: {PALETTE['bg']}; border: 1px solid {PALETTE['line']}; border-radius: 14px; }}
    QFrame#shellMax {{ background: {PALETTE['bg']}; border: 0; border-radius: 0; }}
    QFrame#titleBar {{ background: transparent; border: 0; }}
    QPushButton#winBtn {{
        background: transparent; border: 0; border-radius: 7px;
        color: {PALETTE['ink_soft']}; font-size: 17px; padding: 0;
        min-width: 36px; max-width: 36px; min-height: 32px; max-height: 32px;
    }}
    QPushButton#winBtn:hover {{ background: #EAE5DC; color: {PALETTE['ink']}; }}
    QPushButton#winBtnClose:hover {{ background: {PALETTE['err_bg']}; color: {PALETTE['err']}; }}
    QPushButton#winAction {{
        background: transparent; border: 1px solid transparent; border-radius: 8px;
        color: {PALETTE['ink_soft']}; font-size: 12px; padding: 6px 12px;
    }}
    QPushButton#winAction:hover {{ background: #EFEBE3; border-color: {PALETTE['line']}; color: {PALETTE['ink']}; }}
    QPushButton#winAction[installed="true"] {{ color: {PALETTE['ok']}; background: {PALETTE['ok_bg']}; border-color: #D7E3DA; }}
    QFrame#card {{ background: {PALETTE['card']}; border: 1px solid {PALETTE['line']}; border-radius: 14px; }}
    QFrame#accentBar {{ background: {PALETTE['gold']}; border: 0; border-radius: 2px; }}
    QFrame#divider {{ background: {PALETTE['line']}; border: 0; max-height: 1px; }}
    QLabel#brandTitle {{ font-size: 18px; font-weight: 600; color: {PALETTE['ink']}; }}
    QLabel#brandSub {{ font-size: 12px; color: {PALETTE['ink_faint']}; }}
    QLabel#section {{ font-size: 14px; font-weight: 600; color: {PALETTE['ink']}; }}
    QLabel#hint {{ font-size: 11px; color: {PALETTE['ink_faint']}; }}
    QLabel#field {{ font-size: 12px; color: {PALETTE['ink_soft']}; }}
    QLabel#summary {{ font-size: 11px; color: {PALETTE['ink_faint']}; }}

    QPushButton {{
        background: {PALETTE['card']}; color: {PALETTE['ink']};
        border: 1px solid {PALETTE['line']}; border-radius: 8px;
        padding: 9px 16px; font-size: 12px;
    }}
    QPushButton:hover {{ background: #FAF8F4; border-color: #CFC8BC; }}
    QPushButton:pressed {{ background: #F0ECE5; }}
    QPushButton:disabled {{ color: #C0BBB2; background: #FBFAF8; border-color: #EFECE5; }}
    QPushButton#primary {{
        background: {PALETTE['accent']}; color: #FFFFFF;
        border: 1px solid {PALETTE['accent']}; border-radius: 8px;
        padding: 10px 24px; font-size: 13px; font-weight: 600;
    }}
    QPushButton#primary:hover {{ background: {PALETTE['accent_hover']}; border-color: {PALETTE['accent_hover']}; }}
    QPushButton#ghost {{ background: transparent; border-color: transparent; color: {PALETTE['ink_soft']}; }}
    QPushButton#ghost:hover {{ background: {PALETTE['line_soft']}; border-color: transparent; color: {PALETTE['ink']}; }}
    QPushButton#installed {{ border-color: #D7E3DA; color: {PALETTE['ok']}; background: {PALETTE['ok_bg']}; }}

    QLineEdit, QPlainTextEdit, QComboBox {{
        background: #FCFBF9; color: {PALETTE['ink']};
        border: 1px solid {PALETTE['line']}; border-radius: 8px;
        padding: 9px 12px; font-size: 12px;
        selection-background-color: #DCE6EB;
    }}
    QLineEdit:focus, QPlainTextEdit:focus, QComboBox:focus {{
        background: #FFFFFF; border-color: #9EB4BF;
    }}
    QLineEdit#dir {{ padding: 9px 12px; }}
    QPlainTextEdit#url {{ padding: 11px 13px; }}
    QPlainTextEdit#log {{
        background: #FAF9F6; border: 1px solid {PALETTE['line_soft']};
        border-radius: 9px; padding: 10px 12px; font-size: 11px;
    }}
    QComboBox::drop-down {{ border: 0; width: 26px; }}
    QComboBox::down-arrow {{ image: none; }}
    QComboBox QAbstractItemView {{
        background: #FFFFFF; border: 1px solid {PALETTE['line']};
        border-radius: 7px; padding: 4px; outline: 0; font-size: 12px;
        selection-background-color: {PALETTE['accent_pale']};
    }}

    QTableWidget {{
        background: {PALETTE['card']}; border: 0; outline: 0;
        gridline-color: transparent; font-size: 12px;
    }}
    QTableWidget::item {{ border: 0; padding: 0 8px; }}
    QHeaderView {{ background: transparent; }}
    QHeaderView::section {{
        background: #FAF9F6; color: {PALETTE['ink_soft']};
        font-size: 12px; font-weight: 600; padding: 12px 12px;
        border: 0; border-bottom: 1px solid {PALETTE['line']};
    }}
    QScrollBar:vertical {{ background: transparent; width: 9px; margin: 2px; }}
    QScrollBar::handle:vertical {{ background: #DAD4C9; border-radius: 4px; min-height: 26px; }}
    QScrollBar::handle:vertical:hover {{ background: #C4BCB0; }}
    QScrollBar::add-line:vertical, QScrollBar::sub-line:vertical {{ height: 0; }}
    QScrollBar::add-page:vertical, QScrollBar::sub-page:vertical {{ background: transparent; }}
    QScrollBar:horizontal {{ background: transparent; height: 9px; margin: 2px; }}
    QScrollBar::handle:horizontal {{ background: #DAD4C9; border-radius: 4px; min-width: 26px; }}
    QScrollBar::add-line:horizontal, QScrollBar::sub-line:horizontal {{ width: 0; }}
    QScrollBar::add-page:horizontal, QScrollBar::sub-page:horizontal {{ background: transparent; }}
"""


def _draw_cell_background(painter, option, index):
    bg = QColor(PALETTE["row_alt"] if index.row() % 2 else PALETTE["card"])
    if option.state & QStyle.State_Selected:
        bg = QColor(PALETTE["accent_pale"])
    painter.fillRect(option.rect, bg)
    painter.setPen(QPen(QColor(PALETTE["line_soft"]), 1))
    painter.drawLine(option.rect.bottomLeft(), option.rect.bottomRight())


class CellDelegate(QStyledItemDelegate):
    """常规文本单元格：统一留白、字色与细分隔线"""
    def paint(self, painter, option, index):
        painter.save()
        _draw_cell_background(painter, option, index)
        painter.setRenderHint(QPainter.Antialiasing)
        col = index.column()
        painter.setFont(QFont("Microsoft YaHei UI", 11))
        painter.setPen(QColor(PALETTE["ink"] if col == 0 else PALETTE["ink_soft"]))
        text = str(index.data(Qt.DisplayRole) or "")
        painter.drawText(
            QRectF(option.rect.left() + 14, option.rect.top(),
                   option.rect.width() - 28, option.rect.height()),
            Qt.AlignVCenter | Qt.AlignLeft, text)
        painter.restore()


class ProgressDelegate(CellDelegate):
    """圆角细进度条 + 百分比"""
    def paint(self, painter, option, index):
        painter.save()
        _draw_cell_background(painter, option, index)
        painter.setRenderHint(QPainter.Antialiasing)
        raw = str(index.data(Qt.DisplayRole) or "0").rstrip("%")
        try:
            pct = max(0.0, min(100.0, float(raw)))
        except ValueError:
            pct = 0.0
        r = option.rect
        bar = QRectF(r.left() + 14, r.center().y() - 4, max(20, r.width() - 78), 8)
        painter.setPen(Qt.NoPen)
        painter.setBrush(QColor(PALETTE["track"]))
        painter.drawRoundedRect(bar, 4, 4)
        if pct > 0:
            fill_w = max(8.0, bar.width() * pct / 100.0)
            grad = QLinearGradient(bar.left(), bar.top(), bar.left() + fill_w, bar.top())
            grad.setColorAt(0, QColor(PALETTE["accent"]))
            grad.setColorAt(1, QColor(PALETTE["accent_light"]))
            painter.setBrush(grad)
            painter.drawRoundedRect(QRectF(bar.left(), bar.top(), min(fill_w, bar.width()), bar.height()), 4, 4)
        painter.setPen(QColor(PALETTE["ink_soft"]))
        painter.setFont(QFont("Microsoft YaHei UI", 11))
        painter.drawText(QRectF(r.right() - 56, r.top(), 44, r.height()),
                         Qt.AlignVCenter | Qt.AlignRight, f"{pct:.0f}%")
        painter.restore()


class StatusDelegate(CellDelegate):
    """柔和胶囊状态徽章"""
    def paint(self, painter, option, index):
        painter.save()
        _draw_cell_background(painter, option, index)
        painter.setRenderHint(QPainter.Antialiasing)
        status = str(index.data(Qt.DisplayRole) or "")
        bg, fg = STATUS_COLORS.get(status, (PALETTE["wait_bg"], PALETTE["wait"]))
        r = option.rect
        pill = QRectF(r.left() + 14, r.center().y() - 13, min(92, r.width() - 26), 26)
        painter.setPen(Qt.NoPen)
        painter.setBrush(QColor(bg))
        painter.drawRoundedRect(pill, 13, 13)
        painter.setBrush(QColor(fg))
        painter.drawEllipse(QRectF(pill.left() + 10, pill.center().y() - 3, 6, 6))
        painter.setPen(QColor(fg))
        painter.setFont(QFont("Microsoft YaHei UI", 11))
        painter.drawText(QRectF(pill.left() + 21, pill.top(), pill.width() - 25, pill.height()),
                         Qt.AlignVCenter | Qt.AlignLeft, status)
        painter.restore()


class BrandMark(QWidget):
    """唯一品牌徽章：雾蓝墨圆角 + 香槟金下载箭头"""
    def __init__(self, size=34):
        super().__init__()
        self._size = size
        self.setFixedSize(size, size)

    def paintEvent(self, event):
        s = self._size
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)
        p.setPen(Qt.NoPen)
        p.setBrush(QColor(PALETTE["accent"]))
        p.drawRoundedRect(QRectF(0.5, 0.5, s - 1, s - 1), s * 0.24, s * 0.24)
        p.setBrush(QColor(PALETTE["gold"]))
        p.drawRoundedRect(QRectF(s * 0.46, s * 0.22, s * 0.08, s * 0.34), s * 0.04, s * 0.04)
        p.drawPolygon([QPointF(s * 0.28, s * 0.53), QPointF(s * 0.72, s * 0.53),
                       QPointF(s * 0.50, s * 0.78)])
        p.end()


class TitleBar(QFrame):
    """浅色自绘标题栏：唯一品牌标识 + 浏览器接管按钮 + 窗口控制，不受系统主题影响"""
    def __init__(self, win):
        super().__init__(win)
        self.win = win
        self.setObjectName("titleBar")
        self.setFixedHeight(58)
        lay = QHBoxLayout(self)
        lay.setContentsMargins(18, 0, 10, 0)
        lay.setSpacing(12)
        lay.addWidget(BrandMark(34))
        title = QLabel("FastDownloader")
        title.setObjectName("brandTitle")
        lay.addWidget(title)
        sep = QFrame()
        sep.setObjectName("divider")
        sep.setFixedSize(1, 18)
        lay.addWidget(sep)
        sub = QLabel("多任务多线程下载器")
        sub.setObjectName("brandSub")
        lay.addWidget(sub)
        lay.addStretch()

        win.btn_install = QPushButton("安装浏览器右键")
        win.btn_install.setObjectName("winAction")
        win.btn_install.setProperty("installed", False)
        win.btn_install.clicked.connect(win.do_browser_install)
        btn_uninstall = QPushButton("卸载浏览器右键")
        btn_uninstall.setObjectName("winAction")
        btn_uninstall.clicked.connect(win.do_browser_uninstall)
        lay.addWidget(win.btn_install)
        lay.addWidget(btn_uninstall)
        lay.addSpacing(6)

        self.btn_min = QPushButton("─")
        self.btn_max = QPushButton("□")
        self.btn_close = QPushButton("×")
        for b in (self.btn_min, self.btn_max, self.btn_close):
            b.setObjectName("winBtn")
            b.setToolTip({"─": "最小化", "□": "最大化", "×": "关闭"}[b.text()])
            lay.addWidget(b)
        self.btn_close.setObjectName("winBtnClose")
        self.btn_min.clicked.connect(win.showMinimized)
        self.btn_max.clicked.connect(win.toggle_maximize)
        self.btn_close.clicked.connect(win.close)
        self._drag_origin = None

    def mousePressEvent(self, event):
        if event.button() == Qt.LeftButton:
            self._drag_origin = event.globalPosition().toPoint() - self.win.frameGeometry().topLeft()
            event.accept()

    def mouseMoveEvent(self, event):
        if self._drag_origin is not None:
            if self.win.isMaximized():
                self.win.showNormal()
                self._drag_origin = event.globalPosition().toPoint() - QPoint(
                    self.win.width() // 2, 20)
            self.win.move(event.globalPosition().toPoint() - self._drag_origin)
            event.accept()

    def mouseReleaseEvent(self, event):
        self._drag_origin = None
        event.accept()

    def mouseDoubleClickEvent(self, event):
        if event.button() == Qt.LeftButton:
            self.win.toggle_maximize()
            event.accept()


def make_card(title, hint=""):
    """生成带香槟金竖条标题的白色卡片"""
    card = QFrame()
    card.setObjectName("card")
    lay = QVBoxLayout(card)
    lay.setContentsMargins(20, 16, 20, 16)
    lay.setSpacing(12)
    head = QHBoxLayout()
    head.setSpacing(10)
    bar = QFrame()
    bar.setObjectName("accentBar")
    bar.setFixedSize(3, 17)
    lbl = QLabel(title)
    lbl.setObjectName("section")
    head.addWidget(bar)
    head.addWidget(lbl)
    if hint:
        h = QLabel(hint)
        h.setObjectName("hint")
        head.addWidget(h)
    head.addStretch()
    lay.addLayout(head)
    return card, lay


# ----------------------------- 图形界面 -----------------------------

class MainWindow(QWidget):
    COLS = ["文件名", "大小", "进度", "速度", "状态", "保存文件夹"]

    def __init__(self):
        super().__init__()
        self.setWindowTitle("FastDownloader · 多任务多线程下载器")
        self.setWindowIcon(app_icon())
        self.setWindowFlags(Qt.Window | Qt.FramelessWindowHint)
        self.setAttribute(Qt.WA_TranslucentBackground)
        self.resize(1140, 860)
        self.setMinimumSize(980, 720)
        self.manager = TaskManager()
        self.manager.sig_added.connect(self.on_task_added)
        self.manager.sig_changed.connect(self.on_task_changed)
        self.manager.sig_removed.connect(self.on_task_removed)
        self.manager.sig_log.connect(self.append_log)
        self.manager.sig_done.connect(self.on_task_done)
        self.row_of = {}
        self.build_ui()
        self.pending_timer = QTimer(self)
        self.pending_timer.timeout.connect(self.poll_pending_urls)
        self.pending_timer.start(800)
        self.update_browser_button()

    def toggle_maximize(self):
        if self.isMaximized():
            self.showNormal()
        else:
            self.showMaximized()

    def changeEvent(self, event):
        super().changeEvent(event)
        if event.type() == QEvent.WindowStateChange:
            self._apply_max_state()

    def _apply_max_state(self):
        maximized = self.isMaximized()
        self.shell.setObjectName("shellMax" if maximized else "shell")
        self.shell.setStyleSheet("")
        self.outer.setContentsMargins(0, 0, 0, 0 if maximized else 8)
        self.title_bar.btn_max.setText("❐" if maximized else "□")
        self.title_bar.btn_max.setToolTip("还原" if maximized else "最大化")

    def nativeEvent(self, event_type, message):
        """无边框窗口：边缘 8px 支持系统级拖拽缩放"""
        if event_type in ("windows_generic_MSG", b"windows_generic_MSG"):
            msg = ctypes.wintypes.MSG.from_address(int(message))
            if msg.message == 0x0084:      # WM_NCHITTEST
                lp = msg.lParam
                x = ctypes.c_short(lp & 0xFFFF).value
                y = ctypes.c_short((lp >> 16) & 0xFFFF).value
                r = self.frameGeometry()
                m = 0 if self.isMaximized() else 8
                left = x <= r.left() + m
                right = x >= r.right() - m
                top = y <= r.top() + m
                bottom = y >= r.bottom() - m
                hit = 0
                if top and left:
                    hit = 13
                elif top and right:
                    hit = 14
                elif bottom and left:
                    hit = 16
                elif bottom and right:
                    hit = 17
                elif left:
                    hit = 10
                elif right:
                    hit = 11
                elif top:
                    hit = 12
                elif bottom:
                    hit = 15
                if hit:
                    return True, hit
        return super().nativeEvent(event_type, message)

    def build_ui(self):
        self.setStyleSheet(STYLE_SHEET)
        self.outer = QVBoxLayout(self)
        self.outer.setContentsMargins(8, 8, 8, 8)
        self.shell = QFrame()
        self.shell.setObjectName("shell")
        shadow = QGraphicsDropShadowEffect(self.shell)
        shadow.setBlurRadius(22)
        shadow.setOffset(0, 2)
        shadow.setColor(QColor(45, 40, 30, 36))
        self.shell.setGraphicsEffect(shadow)
        self.outer.addWidget(self.shell)

        root = QVBoxLayout(self.shell)
        root.setContentsMargins(20, 0, 20, 16)
        root.setSpacing(12)
        self.title_bar = TitleBar(self)
        root.addWidget(self.title_bar)

        divider = QFrame()
        divider.setObjectName("divider")
        root.addWidget(divider)

        # 新建任务卡片
        card_add, v_add = make_card("新建下载任务", "每行一个链接，支持批量粘贴")
        self.url_edit = QPlainTextEdit()
        self.url_edit.setObjectName("url")
        self.url_edit.setFixedHeight(84)
        self.url_edit.setPlaceholderText("粘贴一个或多个 http:// / https:// 下载链接，每行一个…")
        v_add.addWidget(self.url_edit)

        r_dir = QHBoxLayout()
        r_dir.setSpacing(8)
        lab_dir = QLabel("保存位置")
        lab_dir.setObjectName("field")
        self.dir_edit = QLineEdit(os.path.join(os.path.expanduser("~"), "Downloads"))
        self.dir_edit.setObjectName("dir")
        btn_choose = QPushButton("浏览…")
        btn_choose.clicked.connect(self.choose_dir)
        btn_open = QPushButton("打开")
        btn_open.setObjectName("ghost")
        btn_open.clicked.connect(self.open_folder)
        r_dir.addWidget(lab_dir)
        r_dir.addWidget(self.dir_edit, 1)
        r_dir.addWidget(btn_choose)
        r_dir.addWidget(btn_open)
        v_add.addLayout(r_dir)

        r_opt = QHBoxLayout()
        r_opt.setSpacing(8)
        for label, widget, items, cur, attr in [
            ("同时下载", "conc_box", ["1", "2", "3", "4"], "2", "max_concurrent"),
            ("每任务线程", "thread_box", ["4", "8", "12", "16", "20", "32"], "12", "default_threads"),
        ]:
            lab = QLabel(label)
            lab.setObjectName("field")
            box = QComboBox()
            box.addItems(items)
            box.setCurrentText(cur)
            box.setFixedWidth(78)
            box.currentTextChanged.connect(
                lambda v, a=attr: setattr(self.manager, a, int(v)))
            setattr(self, widget, box)
            r_opt.addWidget(lab)
            r_opt.addWidget(box)
            r_opt.addSpacing(8)
        r_opt.addStretch()
        btn_add = QPushButton("添加到队列")
        btn_add.setObjectName("primary")
        btn_add.clicked.connect(self.do_add_tasks)
        r_opt.addWidget(btn_add)
        v_add.addLayout(r_opt)
        root.addWidget(card_add)

        # 任务队列卡片
        card_tasks, vt = make_card("任务队列", "双击任务行打开所在文件夹")
        self.table = QTableWidget(0, len(self.COLS))
        self.table.setHorizontalHeaderLabels(self.COLS)
        self.table.setEditTriggers(QAbstractItemView.NoEditTriggers)
        self.table.setSelectionBehavior(QAbstractItemView.SelectRows)
        self.table.setShowGrid(False)
        plain = CellDelegate(self.table)
        self.table.setItemDelegate(plain)
        self.table.setItemDelegateForColumn(2, ProgressDelegate(self.table))
        self.table.setItemDelegateForColumn(4, StatusDelegate(self.table))
        hdr = self.table.horizontalHeader()
        hdr.setFixedHeight(44)
        hdr.setDefaultAlignment(Qt.AlignLeft | Qt.AlignVCenter)
        self.table.setMinimumHeight(220)
        self.table.verticalHeader().setDefaultSectionSize(44)
        hdr.setSectionResizeMode(0, QHeaderView.Stretch)
        for c, w in [(1, 110), (2, 158), (3, 126), (4, 124), (5, 220)]:
            hdr.setSectionResizeMode(c, QHeaderView.Interactive)
            self.table.setColumnWidth(c, w)
        self.table.verticalHeader().setVisible(False)
        self.table.doubleClicked.connect(self.open_task_folder)
        vt.addWidget(self.table)

        hb = QHBoxLayout()
        hb.setSpacing(7)
        for text, fn in [
            ("开始/继续", self.do_resume_selected),
            ("暂停", self.do_pause_selected),
            ("取消", self.do_cancel_selected),
            ("删除任务", self.do_remove_selected),
        ]:
            b = QPushButton(text)
            b.clicked.connect(fn)
            hb.addWidget(b)
        hb.addStretch()
        for text, fn in [
            ("全部继续", self.manager.resume_all),
            ("全部暂停", self.manager.pause_all),
            ("清空已结束", self.manager.clear_finished),
        ]:
            b = QPushButton(text)
            b.setObjectName("ghost")
            b.clicked.connect(fn)
            hb.addWidget(b)
        vt.addLayout(hb)
        root.addWidget(card_tasks, 1)

        # 日志卡片
        card_log, vl = make_card("运行日志")
        self.log = QPlainTextEdit()
        self.log.setObjectName("log")
        self.log.setReadOnly(True)
        self.log.setMaximumHeight(122)
        self.log.setMinimumHeight(90)
        self.log.setFont(QFont("Microsoft YaHei UI", 11))
        vl.addWidget(self.log)
        root.addWidget(card_log)

        foot = QHBoxLayout()
        self.summary = QLabel("共 0 个任务")
        self.summary.setObjectName("summary")
        foot.addWidget(self.summary)
        foot.addStretch()
        ver = QLabel("FastDownloader v1.0.3")
        ver.setObjectName("summary")
        foot.addWidget(ver)
        root.addLayout(foot)

        self.append_log("提示：可批量粘贴链接；双击任务行打开所在文件夹；中断后点击「开始/继续」自动断点续传。")

    def append_log(self, msg, tag=""):
        color = PALETTE["err"] if tag == "err" else (PALETTE["ok"] if tag == "ok" else PALETTE["ink_soft"])
        self.log.appendHtml(f'<span style="color:{PALETTE["ink_faint"]}">[{time.strftime("%H:%M:%S")}]</span> '
                            f'<span style="color:{color}">{msg.replace(chr(10), "<br>")}</span>')
        self.log.moveCursor(QTextCursor.End)

    def update_summary(self):
        tasks = list(self.manager.tasks.values())
        running = sum(1 for t in tasks if t.status in ("下载中", "探测中", "等待中"))
        paused = sum(1 for t in tasks if t.status == "已暂停")
        done = sum(1 for t in tasks if t.status == "已完成")
        self.summary.setText(f"共 {len(tasks)} 个任务  ·  下载中 {running}  ·  已暂停 {paused}  ·  已完成 {done}")

    def choose_dir(self):
        d = QFileDialog.getExistingDirectory(self, "选择下载保存文件夹", self.dir_edit.text().strip())
        if d:
            self.dir_edit.setText(d)

    def open_folder(self):
        folder = self.dir_edit.text().strip()
        if folder and os.path.isdir(folder):
            os.startfile(folder)
        else:
            QMessageBox.warning(self, "提示", "目标文件夹不存在")

    def open_task_folder(self):
        tid = self.selected_tid()
        if not tid:
            return
        item = self.manager.tasks.get(tid)
        if item and os.path.isdir(item.out_dir):
            os.startfile(item.out_dir)

    def selected_tid(self):
        rows = self.table.selectionModel().selectedRows()
        if not rows:
            return None
        for tid, r in self.row_of.items():
            if r == rows[0].row():
                return tid
        return None

    def do_add_tasks(self):
        links = [ln.strip() for ln in self.url_edit.toPlainText().splitlines() if ln.strip()]
        links = [ln for ln in links if ln.startswith(("http://", "https://"))]
        if not links:
            QMessageBox.warning(self, "输入错误", "请粘贴至少一个以 http:// 或 https:// 开头的链接")
            return
        folder = self.dir_edit.text().strip()
        if not folder:
            QMessageBox.warning(self, "输入错误", "请选择保存文件夹")
            return
        try:
            os.makedirs(folder, exist_ok=True)
        except Exception as e:
            QMessageBox.critical(self, "文件夹错误", str(e))
            return
        for url in links:
            self.manager.add(url, folder, auto_start=True)
        self.url_edit.clear()
        self.append_log(f"已添加 {len(links)} 个任务到队列", "ok")

    def on_task_added(self, tid):
        row = self.table.rowCount()
        self.table.insertRow(row)
        self.table.setRowHeight(row, 42)
        self.row_of[tid] = row
        for col in range(len(self.COLS)):
            self.table.setItem(row, col, QTableWidgetItem(""))
        self.on_task_changed(tid)
        self.update_summary()

    def on_task_removed(self, tid):
        row = self.row_of.pop(tid, None)
        if row is not None:
            self.table.removeRow(row)
            for k, r in list(self.row_of.items()):
                if r > row:
                    self.row_of[k] = r - 1
        self.update_summary()

    def on_task_changed(self, tid):
        item = self.manager.tasks.get(tid)
        row = self.row_of.get(tid)
        if not item or row is None:
            return
        pct = (item.done / item.total * 100) if item.total else 0
        spd = f"{item.speed/1048576:.2f} MB/s" if item.speed >= 1048576 else (
            f"{item.speed/1024:.0f} KB/s" if item.speed > 0 else "-")
        eta = (f"{int(item.eta//60)}分{int(item.eta%60):02d}秒" if item.eta is not None else "-")
        vals = [
            item.filename,
            f"{item.total/1048576:.1f} MB" if item.total else "-",
            f"{pct:.1f}%",
            spd if item.status == "下载中" else (f"剩余 {eta}" if item.status == "已暂停" and item.eta else "-"),
            item.status,
            item.out_dir,
        ]
        for col, val in enumerate(vals):
            self.table.item(row, col).setText(val)
        if item.status == "失败" and item.error:
            self.table.item(row, 4).setToolTip(item.error)
        elif item.sha256:
            self.table.item(row, 4).setToolTip(f"SHA256：{item.sha256}")
        self.update_summary()

    def on_task_done(self, tid, ok, msg):
        if ok:
            QMessageBox.information(self, "下载完成", f"文件已下载并校验通过：\n{msg}")

    def do_resume_selected(self):
        tid = self.selected_tid()
        if tid:
            self.manager.resume(tid)

    def do_pause_selected(self):
        tid = self.selected_tid()
        if tid:
            self.manager.pause(tid)

    def do_cancel_selected(self):
        tid = self.selected_tid()
        if tid:
            self.manager.cancel(tid)

    def do_remove_selected(self):
        tid = self.selected_tid()
        if tid:
            self.manager.remove(tid)

    def poll_pending_urls(self):
        if not os.path.isfile(PENDING_FILE):
            return
        try:
            with open(PENDING_FILE, "r+", encoding="utf-8") as f:
                lines = [x.strip() for x in f.read().splitlines() if x.strip()]
                f.seek(0)
                f.truncate()
            for url in lines:
                if url.startswith(("http://", "https://")):
                    self.append_log(f"收到浏览器右键下载：{url}")
                    self.manager.add(url, self.dir_edit.text().strip(), auto_start=True)
        except Exception:
            pass

    def update_browser_button(self):
        installed = is_browser_integration_installed()
        self.btn_install.setText("浏览器右键：已安装" if installed else "安装浏览器右键")
        self.btn_install.setProperty("installed", installed)
        self.btn_install.style().unpolish(self.btn_install)
        self.btn_install.style().polish(self.btn_install)

    def do_browser_install(self):
        ok, info = install_browser_integration()
        self.update_browser_button()
        if not ok:
            QMessageBox.warning(self, "无法安装", info)
            return
        msg = ("浏览器右键接管已注册（Chrome / Edge）。\n\n"
               "还需在浏览器中加载扩展（只需一次）：\n"
               "1. 打开 chrome://extensions 或 edge://extensions\n"
               "2. 开启「开发者模式」\n"
               f"3. 点击「加载已解压的扩展程序」，选择文件夹：\n   {info}\n\n"
               "完成后，在网页链接上右键即可看到「用 FastDownloader 多线程下载」。\n\n"
               "是否现在打开该扩展文件夹？")
        if QMessageBox.information(self, "安装成功", msg, QMessageBox.Yes | QMessageBox.No) == QMessageBox.Yes:
            os.startfile(info)

    def do_browser_uninstall(self):
        _, msg = uninstall_browser_integration()
        self.update_browser_button()
        QMessageBox.information(self, "已卸载", msg + "\n\n如需彻底移除，请同时在浏览器的扩展管理页删除该扩展。")

    def closeEvent(self, event):
        active = [t for t in self.manager.tasks.values() if t.status in ("下载中", "探测中", "等待中")]
        if active:
            res = QMessageBox.question(
                self, "退出确认",
                f"还有 {len(active)} 个任务未完成，退出将中断它们（已完成分片可续传）。确定退出？",
                QMessageBox.Yes | QMessageBox.No)
            if res != QMessageBox.Yes:
                event.ignore()
                return
            self.manager.cancel_all()
        event.accept()


def main():
    if len(sys.argv) >= 2 and sys.argv[1] == "--native-host":
        sys.exit(native_host_main())

    mutex = acquire_single_instance()
    if mutex is None:
        for arg in sys.argv[1:]:
            if arg.startswith(("http://", "https://")):
                submit_url(arg)
        sys.exit(0)

    app = QApplication(sys.argv)
    app.setStyle("Fusion")
    app.setFont(QFont("Microsoft YaHei UI", 11))
    app.setWindowIcon(app_icon())
    w = MainWindow()
    w.show()
    for arg in sys.argv[1:]:
        if arg.startswith(("http://", "https://")):
            w.manager.add(arg, w.dir_edit.text().strip(), auto_start=True)
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
