#pragma once

#ifdef TRACY_ENABLE
#include <Tracy.hpp>

// ---- 区段标记 ----
#define TRACE ZoneScoped
#define TRACE_N(name) ZoneScopedN(name)
#define TRACE_S(depth) ZoneScopedS(depth)
#define TRACE_NS(name, depth) ZoneScopedNS(name, depth)

// ---- 区段属性 ----
#define TRACE_NAME(text, size) ZoneName(text, size)
#define TRACE_NAME_S(text) ZoneName(text, strlen(text))
#define TRACE_TEXT(text, size) ZoneText(text, size)
#define TRACE_TEXT_S(text) ZoneText(text, strlen(text))
#define TRACE_VALUE(value) ZoneValue(value)
#define TRACE_COLOR(color) ZoneColor(color)

// ---- 常用色 (0xRRGGBB) ----
namespace base {
inline constexpr uint32_t kTraceRed = 0xFF0000;
inline constexpr uint32_t kTraceGreen = 0x00FF00;
inline constexpr uint32_t kTraceBlue = 0x0000FF;
inline constexpr uint32_t kTraceYellow = 0xFFFF00;
inline constexpr uint32_t kTraceMagenta = 0xFF00FF;
inline constexpr uint32_t kTraceCyan = 0x00FFFF;
inline constexpr uint32_t kTraceOrange = 0xFFA500;
inline constexpr uint32_t kTraceGray = 0x808080;
inline constexpr uint32_t kTraceWhite = 0xFFFFFF;
inline constexpr uint32_t kTraceLightBlue = 0x87CEEB;
inline constexpr uint32_t kTracePurple = 0x9370DB;
inline constexpr uint32_t kTracePink = 0xFFB6C1;
inline constexpr uint32_t kTraceBrown = 0xA52A2A;
inline constexpr uint32_t kTraceLime = 0x32CD32;
} // namespace base

// ---- 帧与线程 ----
#define TRACE_FRAME FrameMark
#define TRACE_FRAME_N(name) FrameMarkNamed(name)
#define TRACE_THREAD(name) tracy::SetThreadName(name)

// ---- 消息 ----
#define TRACE_MESSAGE(text, size) TracyMessage(text, size)
#define TRACE_MESSAGE_S(text) TracyMessageS(text, strlen(text))

// ---- 内存 ----
#define TRACE_ALLOC(ptr, size) TracyAlloc(ptr, size)
#define TRACE_FREE(ptr) TracyFree(ptr)

// ============================================================================
// 一、Zone Marking(作用域标记 - 核心功能)
// ============================================================================

/**
 * TRACE - 匿名作用域 zone
 *
 * 用法: 在函数/block 入口放一行 TRACE;
 * 效果:
 *   - zone 名字 = 函数名(自动)
 *   - 生命周期 = 作用域(自动 RAII)
 *   - 层级 = 调用栈嵌套(自动)
 *
 * 示例:
 *   void my_function() {
 *     TRACE;  // zone 名字显示为 "my_function"
 *     // ...
 *   }
 *
 * 适用: 80% 情况,函数入口,稳定低开销
 */

/**
 * TRACE_N(name) - 命名作用域 zone
 *
 * 区别: zone 名字由你指定(而不是函数名)
 *
 * 示例:
 *   for (...) {
 *     TRACE_N("InnerLoop");  // UI 显示 "InnerLoop"
 *     // ...
 *   }
 *
 * 适用: pipeline stage, loop block, 想用自定义名字
 * 注意: name 必须是静态字符串
 */

/**
 * TRACE_S(depth) - 带调用栈采集的 zone
 *
 * ⚠️ 重要: depth 不是"自动往下打 N 层"！
 *
 * 真实含义:
 *   - 从当前位置往上采集 depth 层调用栈(使用 dbghelp)
 *   - 每次进入 zone 时触发一次 StackWalk64
 *   - 开销: ~630ns/次(比普通 zone 慢 10 倍+)
 *
 * 示例:
 *   void hot_function() {
 *     TRACE_S(25);  // 采集 25 层调用栈,看谁调用了这个函数
 *     // ...
 *   }
 *
 * 适用:
 *   - 需要看"谁调用了这个函数"
 *   - 深度分析调用关系
 *   - ❌ 不适合高频调用(开销大)
 */

/**
 * TRACE_NS(name, depth) - 命名 + 调用栈采集
 *
 * = TRACE_N + TRACE_S 的组合
 *
 * 示例:
 *   TRACE_NS("SequentialWorker", 25);
 *   // zone 名字 = "SequentialWorker"
 *   // 调用栈深度 = 25 层
 *
 * 适用: 顶层入口函数(如 worker 线程),需要完整调用栈分析
 */

// ============================================================================
// 二、Zone Attributes(zone 属性 - 附加信息)
// ============================================================================
// ⚠️ 必须写在 zone 作用域内部

/**
 * TRACE_NAME / TRACE_NAME_S - 运行时改名
 *
 * 用法: 在 TRACE; 之后调用,动态修改 zone 名字
 *
 * 示例:
 *   TRACE;
 *   TRACE_NAME_S(asset.name.c_str());  // 名字 = 运行时变量
 *
 * 注意: 比 TRACE_N 慢(需要 runtime copy)
 */

/**
 * TRACE_TEXT / TRACE_TEXT_S - 附加说明文本
 *
 * 用法: 给 zone 添加额外信息(UI 右侧显示)
 *
 * 示例:
 *   TRACE_N("DateLoop");
 *   TRACE_TEXT_S(date_str.c_str());  // 显示日期
 *
 * 适用: 参数、状态、分支说明
 */

/**
 * TRACE_VALUE(value) - 附加数值
 *
 * 用法: 给 zone 附一个 int64/double(Tracy 可画时间序列)
 *
 * 示例:
 *   TRACE_N("ProcessBatch");
 *   TRACE_VALUE(n_orders);  // 显示订单数
 *
 * 适用: feature/indicator 统计
 */

/**
 * TRACE_COLOR(color) - 改显示颜色
 *
 * 用法: 纯 UI,不影响性能统计
 *
 * 示例:
 *   TRACE;
 *   TRACE_COLOR(0xFF0000);  // 红色(RGB)
 */

// ============================================================================
// 三、Frame & Thread(时间轴结构)
// ============================================================================

/**
 * TRACE_FRAME - 帧标记
 *
 * 用法: 标记一个逻辑"帧"(Tracy UI 按帧切分时间轴)
 *
 * 示例:
 *   for (int day = 0; day < days; ++day) {
 *     // ... 处理一天数据 ...
 *     TRACE_FRAME;  // 标记一帧结束
 *   }
 *
 * 适用: tick, bar, batch, epoch(非图形项目也非常有用)
 */

/**
 * TRACE_FRAME_N(name) - 命名帧
 *
 * 用法: 多 frame 流(不同子系统独立帧)
 *
 * 示例:
 *   TRACE_FRAME_N("Strategy");
 *   TRACE_FRAME_N("IO");
 */

/**
 * TRACE_THREAD(name) - 线程命名
 *
 * 用法: 线程入口调用一次
 *
 * 示例:
 *   TRACE_THREAD("worker_0");
 *
 * 强烈建议: 否则 Windows 下全是 Thread 1234
 */

// ============================================================================
// 四、Messages(离散事件)
// ============================================================================

/**
 * TRACE_MESSAGE / TRACE_MESSAGE_S - 即时消息
 *
 * 用法: 记录离散事件(不形成层级)
 *
 * 示例:
 *   TRACE_MESSAGE_S("Order rejected");
 *
 * 适用: 比 printf/log 更好(时间轴可见)
 */

// ============================================================================
// 五、Memory(分配追踪)
// ============================================================================

/**
 * TRACE_ALLOC / TRACE_FREE - 内存分配追踪
 *
 * 用法: 显式标记内存操作(Tracy 画内存曲线)
 *
 * 示例:
 *   void* ptr = malloc(size);
 *   TRACE_ALLOC(ptr, size);
 *   // ...
 *   TRACE_FREE(ptr);
 *   free(ptr);
 *
 * 注意: 如果已 hook allocator,可以不用
 */

#else

// ---- 未开剖析时全为空 ----
#define TRACE
#define TRACE_N(name)
#define TRACE_S(depth)
#define TRACE_NS(name, depth)

#define TRACE_NAME(text, size)
#define TRACE_NAME_S(text)
#define TRACE_TEXT(text, size)
#define TRACE_TEXT_S(text)
#define TRACE_VALUE(value)
#define TRACE_COLOR(color)

#define TRACE_FRAME
#define TRACE_FRAME_N(name)
#define TRACE_THREAD(name)

#define TRACE_MESSAGE(text, size)
#define TRACE_MESSAGE_S(text)

#define TRACE_ALLOC(ptr, size)
#define TRACE_FREE(ptr)

#endif

// ============================================================================
// 快速参考表
// ============================================================================
//
// 宏                     | 用途                  | 开销  | 自动递归?
// -----------------------|-----------------------|-------|------------
// TRACE                  | 匿名 zone             | 极低  | ❌
// TRACE_N(name)          | 命名 zone             | 极低  | ❌
// TRACE_S(depth)         | zone + 调用栈采集     | 高    | ❌
// TRACE_NS(name, depth)  | 命名 + 调用栈         | 高    | ❌
// TRACE_NAME* / TEXT*    | 运行时附加信息        | 低    | —
// TRACE_FRAME             | 时间轴分帧            | 极低  | —
// TRACE_THREAD            | 线程命名              | 一次  | —
// TRACE_MESSAGE           | 离散事件              | 低    | —
//
// ⚠️ 重要提醒:
// 1. 所有宏都是"手动打桩",不会自动递归或展开
// 2. TRACE_S/TRACE_NS 的 depth 是"调用栈采集深度",不是"自动插桩深度"
// 3. 99% 情况只需要 TRACE / TRACE_N,少用 TRACE_S/TRACE_NS
//
// ============================================================================
