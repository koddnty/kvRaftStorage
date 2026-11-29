// 崩溃现场捕获工具（可选）：把 SIGSEGV/SIGILL/SIGABRT 的调用栈打到 stderr。
//
// 用法：
//   g++ -shared -fPIC -O0 -o /tmp/sigbt.so src/web/monitor/tools/sighandler.cc -ldl
//   LD_PRELOAD=/tmp/sigbt.so ./kvRaft -i 0 2>&1 | tee n0.log
//
// 崩溃时会输出：
//   === SIGNAL 11 pc=0x... ===
//     [00] /path/kvRaft + 0x12345
//     ...
// 再用 addr2line -f -C -e <二进制> 0x12345 定位到源码行。
#include <dlfcn.h>
#include <execinfo.h>
#include <signal.h>
#include <stdio.h>
#include <unistd.h>

static void handler(int sig, siginfo_t* si, void*) {
    char buf[512];
    void* frames[64];
    const int n = backtrace(frames, 64);

    int len = snprintf(buf, sizeof(buf), "\n=== SIGNAL %d pc=%p ===\n", sig, si->si_addr);
    write(STDERR_FILENO, buf, static_cast<size_t>(len));

    for (int i = 0; i < n; ++i) {
        Dl_info info{};
        if (dladdr(frames[i], &info) && info.dli_fname) {
            len = snprintf(buf, sizeof(buf), "  [%02d] %s + 0x%lx\n", i, info.dli_fname,
                           static_cast<unsigned long>(static_cast<char*>(frames[i]) -
                                                      static_cast<char*>(info.dli_fbase)));
        } else {
            len = snprintf(buf, sizeof(buf), "  [%02d] %p\n", i, frames[i]);
        }
        write(STDERR_FILENO, buf, static_cast<size_t>(len));
    }
    _exit(99);
}

__attribute__((constructor)) static void setup() {
    static char alt_stack[131072];
    stack_t ss{alt_stack, 0, sizeof(alt_stack)};
    sigaltstack(&ss, nullptr);

    struct sigaction sa{};
    sa.sa_sigaction = handler;
    sa.sa_flags = SA_SIGINFO | SA_ONSTACK;
    sigaction(SIGSEGV, &sa, nullptr);
    sigaction(SIGILL, &sa, nullptr);
    sigaction(SIGABRT, &sa, nullptr);
}
