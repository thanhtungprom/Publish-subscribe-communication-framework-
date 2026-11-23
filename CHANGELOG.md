# Changelog

## 2026-11-16 — Fix IDE/LSP Header Resolution (`include/`)

### Vấn đề (Problem)
- Các file nguồn trong `src/server/`, `src/common/`, `src/client/` sử dụng `#include "server_epoll.h"` (và các header khác trong `include/`).
- `Makefile` đã có cờ `-Iinclude`, nhưng project chưa có `compile_commands.json` hay cấu hình IDE/LSP nên `clangd` / VS Code IntelliSense không tìm thấy các file header trong `include/`.

### Thay đổi (Changes)
1. **[Makefile](Makefile)**: Thêm target `compile_commands` để tự động sinh `compile_commands.json` khớp với `CC` và `CFLAGS` (bao gồm `-Iinclude`, `-std=gnu11`, `-D_GNU_SOURCE`) mà không cần cài thêm công cụ ngoài như `bear`.
2. **[.clangd](.clangd)**: Cấu hình `CompilationDatabase: .` cho `clangd` LSP (VS Code, Cursor, Antigravity, Neovim, v.v.).
3. **[.vscode/c_cpp_properties.json](.vscode/c_cpp_properties.json)**: Cấu hình `includePath` (`${workspaceFolder}/include`) và `compileCommands` cho VS Code C/C++ Extension.
4. **[.gitignore](.gitignore)**: Bỏ qua `build/`, `bin/`, và `compile_commands.json` (do chứa đường dẫn tuyệt đối theo từng máy).

### Hướng dẫn cho đồng nghiệp (For Teammates)
- Sau khi copy/clone project về máy (hoặc sau khi thêm file `.c` mới vào `Makefile`), chạy:
  ```sh
  make compile_commands
  ```
- **Lưu ý môi trường**: Project sử dụng `<sys/epoll.h>` (API riêng của Linux). Trên macOS, IDE sẽ giải quyết được toàn bộ header trong `include/`, nhưng để biên dịch và chạy server cần dùng Linux / Docker / VM.
