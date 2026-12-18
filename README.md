# 下载器 0.5.9

Windows 桌面下载器，使用 Rust、Tauri 2 和 Vue 3。支持下载记录搜索、文件定位和浏览器扩展。

## 使用

下载并运行 [dloader.exe](https://github.com/seeyouline/dloader/releases/download/v0.5.9/dloader.exe)。需要 Microsoft Edge WebView2 运行时。浏览器扩展及安装说明见 extension 目录。

## 本地构建

安装 Rust MSVC 工具链、Visual Studio C++ 生成工具和 Windows SDK。在工程根目录运行 `build.cmd app`。前端无需 Node.js 构建。

第三方组件说明见 package/第三方许可.txt。源码包不含 WebView2 安装程序。

