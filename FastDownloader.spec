# -*- mode: python ; coding: utf-8 -*-


a = Analysis(
    ['fast_download_gui.py'],
    pathex=[],
    binaries=[],
    datas=[('app_icon.ico', '.')],
    hiddenimports=[],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
    optimize=0,
)

# 裁剪界面未使用的 Qt 模块与插件，减小单文件体积
_keep_plugins = ('platforms\\qwindows.dll', 'imageformats\\qico.dll')
_drop = ('qt6qml', 'qt6quick', 'qt6pdf', 'qt6svg', 'qt6virtualkeyboard',
         'opengl32sw', 'qt6opengl', 'qtnetwork.pyd')

def _keep(binary):
    name = binary[0].replace('/', '\\').lower()
    if '\\plugins\\' in name:
        return any(k in name for k in _keep_plugins)
    return not any(d in name for d in _drop)

a.binaries = [b for b in a.binaries if _keep(b)]
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name='FastDownloader',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    runtime_tmpdir=None,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon=['app_icon.ico'],
)
