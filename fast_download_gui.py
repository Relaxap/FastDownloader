"""FastDownloader —— 多线程下载器（Qt 图形界面 / 多任务队列 / 浏览器右键接管）

功能：
  - 批量添加链接、多任务并发队列、单任务与批量暂停/继续/取消/删除
  - 选择保存文件夹、文件名与线程数可调
  - Range 多线程分片、断点续传、失败重试与签名链接自动刷新
  - 进度/速度/剩余时间实时显示，大小 + ZIP + SHA256 校验
  - Chrome / Edge 链接右键菜单接管（MV3 扩展 + Native Messaging + 单实例投递）
"""

import ctypes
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

from PySide6.QtCore import QObject, QTimer, Signal
from PySide6.QtGui import QColor, QFont, QTextCursor
from PySide6.QtWidgets import (
    QAbstractItemView, QApplication, QComboBox, QFileDialog, QGroupBox,
    QHBoxLayout, QHeaderView, QLabel, QLineEdit, QMessageBox, QPlainTextEdit,
    QPushButton, QTableWidget, QTableWidgetItem, QVBoxLayout, QWidget,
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


# ----------------------------- 图形界面 -----------------------------

class MainWindow(QWidget):
    COLS = ["文件名", "大小", "进度", "速度", "状态", "保存文件夹"]

    def __init__(self):
        super().__init__()
        self.setWindowTitle("FastDownloader · 多任务多线程下载器")
        self.resize(980, 720)
        self.setMinimumSize(860, 620)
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

    def build_ui(self):
        root = QVBoxLayout(self)
        root.setContentsMargins(14, 12, 14, 12)
        root.setSpacing(8)

        head = QHBoxLayout()
        title = QLabel("FastDownloader  多线程下载器")
        title.setFont(QFont("Microsoft YaHei UI", 15, QFont.Bold))
        sub = QLabel("  多任务队列 · 分片加速 · 断点续传 · 浏览器右键接管")
        sub.setStyleSheet("color:#666;")
        head.addWidget(title)
        head.addWidget(sub)
        head.addStretch()
        self.btn_install = QPushButton("安装浏览器右键")
        self.btn_install.clicked.connect(self.do_browser_install)
        btn_uninstall = QPushButton("卸载浏览器右键")
        btn_uninstall.clicked.connect(self.do_browser_uninstall)
        head.addWidget(self.btn_install)
        head.addWidget(btn_uninstall)
        root.addLayout(head)

        # 链接输入（支持批量多行）
        g_add = QGroupBox("添加下载任务（每行一个链接，可一次粘贴多个）")
        v_add = QVBoxLayout(g_add)
        self.url_edit = QPlainTextEdit()
        self.url_edit.setFixedHeight(64)
        self.url_edit.setPlaceholderText("粘贴一个或多个 http:// / https:// 下载链接，每行一个…")
        v_add.addWidget(self.url_edit)
        r_add = QHBoxLayout()
        r_add.addWidget(QLabel("保存到文件夹："))
        self.dir_edit = QLineEdit(os.path.join(os.path.expanduser("~"), "Downloads"))
        btn_choose = QPushButton("选择文件夹…")
        btn_choose.clicked.connect(self.choose_dir)
        btn_open = QPushButton("打开")
        btn_open.clicked.connect(self.open_folder)
        r_add.addWidget(self.dir_edit, 1)
        r_add.addWidget(btn_choose)
        r_add.addWidget(btn_open)
        r_add.addSpacing(10)
        r_add.addWidget(QLabel("同时下载："))
        self.conc_box = QComboBox()
        self.conc_box.addItems(["1", "2", "3", "4"])
        self.conc_box.setCurrentText("2")
        self.conc_box.currentTextChanged.connect(
            lambda v: setattr(self.manager, "max_concurrent", int(v)))
        r_add.addWidget(self.conc_box)
        r_add.addWidget(QLabel("每任务线程："))
        self.thread_box = QComboBox()
        self.thread_box.addItems(["4", "8", "12", "16", "20", "32"])
        self.thread_box.setCurrentText("12")
        self.thread_box.currentTextChanged.connect(
            lambda v: setattr(self.manager, "default_threads", int(v)))
        r_add.addWidget(self.thread_box)
        btn_add = QPushButton("添加到队列")
        btn_add.setObjectName("primary")
        btn_add.clicked.connect(self.do_add_tasks)
        r_add.addWidget(btn_add)
        v_add.addLayout(r_add)
        root.addWidget(g_add)

        # 任务列表
        g_tasks = QGroupBox("任务队列")
        vt = QVBoxLayout(g_tasks)
        self.table = QTableWidget(0, len(self.COLS))
        self.table.setHorizontalHeaderLabels(self.COLS)
        self.table.setEditTriggers(QAbstractItemView.NoEditTriggers)
        self.table.setSelectionBehavior(QAbstractItemView.SelectRows)
        self.table.setAlternatingRowColors(True)
        hdr = self.table.horizontalHeader()
        hdr.setSectionResizeMode(0, QHeaderView.Stretch)
        for c, w in [(1, 90), (2, 110), (3, 100), (4, 90), (5, 190)]:
            hdr.setSectionResizeMode(c, QHeaderView.Interactive)
            self.table.setColumnWidth(c, w)
        self.table.verticalHeader().setVisible(False)
        self.table.doubleClicked.connect(self.open_task_folder)
        vt.addWidget(self.table)

        hb = QHBoxLayout()
        for text, fn in [
            ("开始/继续", self.do_resume_selected),
            ("暂停", self.do_pause_selected),
            ("取消", self.do_cancel_selected),
            ("删除任务", self.do_remove_selected),
            ("全部继续", self.manager.resume_all),
            ("全部暂停", self.manager.pause_all),
            ("清空已结束", self.manager.clear_finished),
        ]:
            b = QPushButton(text)
            b.clicked.connect(fn)
            hb.addWidget(b)
        hb.addStretch()
        vt.addLayout(hb)
        root.addWidget(g_tasks, 1)

        # 日志
        g_log = QGroupBox("运行日志")
        vl = QVBoxLayout(g_log)
        self.log = QPlainTextEdit()
        self.log.setReadOnly(True)
        self.log.setMaximumHeight(150)
        self.log.setFont(QFont("Consolas", 9))
        self.log.setStyleSheet("background:#fafafa;")
        vl.addWidget(self.log)
        root.addWidget(g_log)

        self.setStyleSheet("""
            QPushButton { padding: 5px 11px; border: 1px solid #c8d2dc; border-radius: 4px; background: #fff; }
            QPushButton:hover { background: #eef4fb; }
            QPushButton:disabled { color: #999; background: #f3f3f3; }
            QPushButton#primary { background: #1a73e8; color: #fff; border-color: #1a73e8; font-weight: bold; }
            QPushButton#primary:hover { background: #1765cc; }
            QLineEdit, QPlainTextEdit, QComboBox { border: 1px solid #c8d2dc; border-radius: 4px; padding: 4px 7px; }
            QGroupBox { font-weight: bold; margin-top: 6px; }
            QGroupBox::title { subcontrol-origin: margin; left: 10px; padding: 0 4px; }
            QTableWidget { border: 1px solid #d8e0e8; gridline-color: #e8eef4; }
        """)
        self.append_log("提示：可批量粘贴链接；双击任务行打开所在文件夹；中断后点击「开始/继续」自动断点续传。")

    def append_log(self, msg, tag=""):
        color = "#c00000" if tag == "err" else ("#007a33" if tag == "ok" else "#222222")
        self.log.appendHtml(f'<span style="color:{color}">[{time.strftime("%H:%M:%S")}] '
                            f'{msg.replace(chr(10), "<br>")}</span>')
        self.log.moveCursor(QTextCursor.End)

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
        self.row_of[tid] = row
        for col in range(len(self.COLS)):
            self.table.setItem(row, col, QTableWidgetItem(""))
        self.on_task_changed(tid)

    def on_task_removed(self, tid):
        row = self.row_of.pop(tid, None)
        if row is not None:
            self.table.removeRow(row)
            for k, r in list(self.row_of.items()):
                if r > row:
                    self.row_of[k] = r - 1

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
            item.status + (f"（{item.error}）" if item.status == "失败" and item.error else ""),
            item.out_dir,
        ]
        for col, val in enumerate(vals):
            cell = self.table.item(row, col)
            cell.setText(val)
            if col == 4:
                color = {"已完成": "#007a33", "失败": "#c00000", "已暂停": "#b06000"}.get(item.status, "#222222")
                cell.setForeground(QColor(color))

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
        self.btn_install.setText("浏览器右键：已安装" if is_browser_integration_installed()
                                 else "安装浏览器右键")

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
    app.setFont(QFont("Microsoft YaHei UI", 9))
    w = MainWindow()
    w.show()
    for arg in sys.argv[1:]:
        if arg.startswith(("http://", "https://")):
            w.manager.add(arg, w.dir_edit.text().strip(), auto_start=True)
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
