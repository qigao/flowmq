# Windows 并行 socket 测试的临时证书

普通 socket 和 peer pool 测试使用同一份 TLS 测试代码。两组并行运行时，曾在 `test_flowmq_socket.c` 的 `tt_remove_file(ca_path)` 处返回 -1，串行复跑通过。

所用 TinyTest 的 Windows 实现先通过 `GetTempFileNameA` 创建文件。调用者指定后缀时，它再通过 `MoveFileExA` 改名并允许替换已有目标。系统保证创建时的临时名唯一，改后缀后的路径可能被另一进程复用。TLS fixture 直接使用 TinyTest 创建的原始路径，证书内容仍为 PEM。

修订后执行 `ctest --preset native-release-user -LE benchmark -j 3 --output-on-failure`，两组 socket 测试均通过，功能回归共 50/50 项通过。

# llvm-mingw 的 TurboDB 发布输入

TurboDB.Native 0.1.1 的 Windows 资产按 RID 命名，导入的 MSVC 运行时和 DLL 名称与 llvm-mingw 的 Salts SDK 不匹配。恢复该包后，持久投递的 Windows 测试以 `0xc0000135` 退出。使用 TurboDB 0.1.2 发布清单内的 `windows-llvm-mingw-x64` SDK，并按该清单选择 SaltsBase 0.1.8、CMeta 0.1.7、SaltsUtils 0.1.5 和 SaltsCNet 0.1.15。发布恢复入口校验每个平台的依赖摘要。重新配置并构建 `ci-llvm-mingw-x64-release-user` 后，`ctest --preset ci-llvm-mingw-x64-release-user -L flowmq-delivery` 的两个测试均通过。

# Slate 0.1.14 的 Windows 构建清单

沿用 `http-services` 的 `slates/Platforms.json`、`slates/Tools.json` 和 `third_party/module.json` 布局。Windows Slate 与 CMake 使用同一套已恢复 SDK，Slate 从对应 triplet 直接链接归档。IDL 任务将编译器、运行库和已安装模板声明为输入，改动任一输入会触发 Ninja 重新生成。

Slate 0.1.14 将候选工具链的 `vcpkgTriplet` 视为字面值，也将 `sources.files` 中的通配符当成文件名。环境变量只选择已恢复的 `VCPKG_INSTALLED_DIR`，工具链直接声明对应 triplet。库清单列出实际源文件，同配置的测试源可用 `forEach` 匹配。

Slate 在共享库边界结束链接遍历。MDP 直接调用 Salts Core 的内存和同步 API，因此清单显式链接 `saltsbase_core`。`test.environment` 使用字面值，持久投递测试以 DLL 暂存目录为工作目录，并用相对路径加载 SQLite 驱动。`slate test --preset tests --label flowmq-delivery` 验证了投递与崩溃恢复。

Slate 测试保留 CTest 显式声明的超时。Windows 两套 socket 测试分别用了 92.67 秒和 95.36 秒，指定 60 秒会在 FIFO 环绕用例结束前终止。用 `slate test --preset tests --list` 核对注册，再用 `slate test --preset tests` 验证链接及运行时依赖。`llvm-readobj --coff-exports` 对照 CMake Release 产物，106 个导出名称和序号一致。

# Slate 0.1.25 与固定版本的 SDK

SDK 使用 Slate 原始目录 provider。构建时必须区分宿主 IDL 工具和目标库；Android 使用宿主的 salts-idlc 及模板。安装时打包 Slate 消费方所需的头文件、链接输入和运行库。CMake 消费方继续通过已安装的 FlowMQConfig.cmake 取得原有命名目标和固定版本依赖。

Windows 上，libzmq.dll 的导入表包含 libc++.dll、libunwind.dll 和 libwinpthread-1.dll。仅暂存 libzmq.dll 会使批量测试进程在启动时返回 0xc0000135。LLVM-MinGW 的工具链清单声明这三个运行库后，`slate test --preset zmq --filter test_bench_flowmq_batch` 的三个测试均通过。
