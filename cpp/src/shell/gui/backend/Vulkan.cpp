// Vulkan 渲染后端 (shell/gui/backend/Backend.hpp 的五件): 上下文 = 实例 / 设备 / 队列 / 描述符池 + 窗口的交换链; 一帧 = 交换链随帧缓冲 → 清屏 → 画 ImGui 图元 → 呈现

#include "imgui.h"
#include "imgui_impl_glfw.h"
#include "imgui_impl_vulkan.h"
#include "shell/gui/backend/Backend.hpp"

#define GLFW_INCLUDE_NONE
#define GLFW_INCLUDE_VULKAN
#include <GLFW/glfw3.h>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <vector>
#include <vulkan/vulkan.h>

namespace shell::gui::backend {

const char *const kName = "Vulkan";

namespace {

// 上下文 (open 建 ⇄ close 拆)
struct Ctx {
  VkAllocationCallbacks *alloc = nullptr;
  VkInstance instance = VK_NULL_HANDLE;
  VkPhysicalDevice gpu = VK_NULL_HANDLE;
  VkDevice device = VK_NULL_HANDLE;
  uint32_t family = UINT32_MAX; // 图形队列族
  VkQueue queue = VK_NULL_HANDLE;
  VkDescriptorPool pool = VK_NULL_HANDLE;
  ImGui_ImplVulkanH_Window wd; // 窗口的交换链 / 渲染通道 / 帧缓冲
  int min_images = 2;
  bool stale = false;               // 交换链过期 (取图 / 呈现报的): 下次开帧重建
  ImGui_ImplVulkan_InitInfo info{}; // ImGui 渲染后端的装配 (open 填)
} g;

// ---- 上下文的件 ----
// 调用结果 (ImGui 渲染后端同用): 负 = 失败
void vk([[maybe_unused]] VkResult r) { assert(r >= 0 && "Vulkan 调用失败"); }
bool has_ext(const std::vector<VkExtensionProperties> &have, const char *name) {
  for (const VkExtensionProperties &p : have)
    if (std::strcmp(p.extensionName, name) == 0)
      return true;
  return false;
}
// 实例: GLFW 要的扩展 + 可用即开的 (物理设备属性 2 / 可移植枚举)
void make_instance() {
  uint32_t n = 0;
  const char **req = glfwGetRequiredInstanceExtensions(&n);
  std::vector<const char *> exts(req, req + n);
  uint32_t m = 0;
  vk(vkEnumerateInstanceExtensionProperties(nullptr, &m, nullptr));
  std::vector<VkExtensionProperties> have(m);
  vk(vkEnumerateInstanceExtensionProperties(nullptr, &m, have.data()));
  VkInstanceCreateInfo ci = {};
  ci.sType = VK_STRUCTURE_TYPE_INSTANCE_CREATE_INFO;
  if (has_ext(have, VK_KHR_GET_PHYSICAL_DEVICE_PROPERTIES_2_EXTENSION_NAME))
    exts.push_back(VK_KHR_GET_PHYSICAL_DEVICE_PROPERTIES_2_EXTENSION_NAME);
#ifdef VK_KHR_PORTABILITY_ENUMERATION_EXTENSION_NAME
  if (has_ext(have, VK_KHR_PORTABILITY_ENUMERATION_EXTENSION_NAME)) {
    exts.push_back(VK_KHR_PORTABILITY_ENUMERATION_EXTENSION_NAME);
    ci.flags |= VK_INSTANCE_CREATE_ENUMERATE_PORTABILITY_BIT_KHR;
  }
#endif
  ci.enabledExtensionCount = static_cast<uint32_t>(exts.size());
  ci.ppEnabledExtensionNames = exts.data();
  vk(vkCreateInstance(&ci, g.alloc, &g.instance));
}
// 物理设备: 独显 > 集显 > 首个
VkPhysicalDevice pick_gpu() {
  uint32_t n = 0;
  vk(vkEnumeratePhysicalDevices(g.instance, &n, nullptr));
  std::vector<VkPhysicalDevice> gpus(n);
  vk(vkEnumeratePhysicalDevices(g.instance, &n, gpus.data()));
  assert(!gpus.empty() && "没有 Vulkan 设备");
  for (const VkPhysicalDeviceType want : {VK_PHYSICAL_DEVICE_TYPE_DISCRETE_GPU, VK_PHYSICAL_DEVICE_TYPE_INTEGRATED_GPU})
    for (const VkPhysicalDevice d : gpus) {
      VkPhysicalDeviceProperties p;
      vkGetPhysicalDeviceProperties(d, &p);
      if (p.deviceType == want)
        return d;
    }
  return gpus[0];
}
// 逻辑设备 + 图形队列: 交换链扩展 (+ 可移植子集, 可用即开)
void make_device() {
  uint32_t n = 0;
  vkGetPhysicalDeviceQueueFamilyProperties(g.gpu, &n, nullptr);
  std::vector<VkQueueFamilyProperties> fams(n);
  vkGetPhysicalDeviceQueueFamilyProperties(g.gpu, &n, fams.data());
  for (uint32_t i = 0; i < n && g.family == UINT32_MAX; ++i)
    if (fams[i].queueFlags & VK_QUEUE_GRAPHICS_BIT)
      g.family = i;
  assert(g.family != UINT32_MAX && "设备没有图形队列");
  std::vector<const char *> exts = {VK_KHR_SWAPCHAIN_EXTENSION_NAME};
#ifdef VK_KHR_PORTABILITY_SUBSET_EXTENSION_NAME
  uint32_t m = 0;
  vk(vkEnumerateDeviceExtensionProperties(g.gpu, nullptr, &m, nullptr));
  std::vector<VkExtensionProperties> have(m);
  vk(vkEnumerateDeviceExtensionProperties(g.gpu, nullptr, &m, have.data()));
  if (has_ext(have, VK_KHR_PORTABILITY_SUBSET_EXTENSION_NAME))
    exts.push_back(VK_KHR_PORTABILITY_SUBSET_EXTENSION_NAME);
#endif
  const float priority = 1.0f;
  VkDeviceQueueCreateInfo qi = {};
  qi.sType = VK_STRUCTURE_TYPE_DEVICE_QUEUE_CREATE_INFO;
  qi.queueFamilyIndex = g.family;
  qi.queueCount = 1;
  qi.pQueuePriorities = &priority;
  VkDeviceCreateInfo ci = {};
  ci.sType = VK_STRUCTURE_TYPE_DEVICE_CREATE_INFO;
  ci.queueCreateInfoCount = 1;
  ci.pQueueCreateInfos = &qi;
  ci.enabledExtensionCount = static_cast<uint32_t>(exts.size());
  ci.ppEnabledExtensionNames = exts.data();
  vk(vkCreateDevice(g.gpu, &ci, g.alloc, &g.device));
  vkGetDeviceQueue(g.device, g.family, 0, &g.queue);
}
// 描述符池 (ImGui 的字体 / 贴图)
void make_pool() {
  const VkDescriptorPoolSize sizes[] = {{VK_DESCRIPTOR_TYPE_COMBINED_IMAGE_SAMPLER, 1000}};
  VkDescriptorPoolCreateInfo ci = {};
  ci.sType = VK_STRUCTURE_TYPE_DESCRIPTOR_POOL_CREATE_INFO;
  ci.flags = VK_DESCRIPTOR_POOL_CREATE_FREE_DESCRIPTOR_SET_BIT;
  ci.maxSets = 1000;
  ci.poolSizeCount = static_cast<uint32_t>(IM_ARRAYSIZE(sizes));
  ci.pPoolSizes = sizes;
  vk(vkCreateDescriptorPool(g.device, &ci, g.alloc, &g.pool));
}
// 交换链 / 渲染通道 / 帧缓冲按帧缓冲 w × h (重) 建
void resize(int w, int h) {
  ImGui_ImplVulkanH_CreateOrResizeWindow(g.instance, g.gpu, g.device, &g.wd, g.family, g.alloc, w, h, g.min_images, VK_IMAGE_USAGE_COLOR_ATTACHMENT_BIT);
}
// 窗口的表面 + 交换链: 表面格式 / 呈现模式 (垂直同步 = FIFO) + 底色
void make_window(GLFWwindow *window, bool vsync) {
  vk(glfwCreateWindowSurface(g.instance, window, g.alloc, &g.wd.Surface));
  VkBool32 wsi = VK_FALSE;
  vkGetPhysicalDeviceSurfaceSupportKHR(g.gpu, g.family, g.wd.Surface, &wsi);
  assert(wsi == VK_TRUE && "物理设备不支持 WSI");
  const VkFormat formats[] = {VK_FORMAT_B8G8R8A8_UNORM, VK_FORMAT_R8G8B8A8_UNORM, VK_FORMAT_B8G8R8_UNORM, VK_FORMAT_R8G8B8_UNORM};
  g.wd.SurfaceFormat = ImGui_ImplVulkanH_SelectSurfaceFormat(g.gpu, g.wd.Surface, formats, IM_ARRAYSIZE(formats), VK_COLORSPACE_SRGB_NONLINEAR_KHR);
  const VkPresentModeKHR modes[] = {vsync ? VK_PRESENT_MODE_FIFO_KHR : VK_PRESENT_MODE_IMMEDIATE_KHR};
  g.wd.PresentMode = ImGui_ImplVulkanH_SelectPresentMode(g.gpu, g.wd.Surface, modes, IM_ARRAYSIZE(modes));
  int w, h;
  glfwGetFramebufferSize(window, &w, &h);
  resize(w, h);
  for (int c = 0; c < 4; ++c)
    g.wd.ClearValue.color.float32[c] = kClear[c];
}

// 建: 实例 → 物理设备 → 逻辑设备 + 队列 → 描述符池 → 窗口的交换链; 填 ImGui 渲染后端的装配
void open(GLFWwindow *window, bool vsync) {
  assert(glfwVulkanSupported() && "本机不支持 Vulkan: 查驱动或改用 OpenGL 后端");
  make_instance();
  g.gpu = pick_gpu();
  make_device();
  make_pool();
  make_window(window, vsync);
  ImGui_ImplVulkan_InitInfo &i = g.info;
  i.Instance = g.instance, i.PhysicalDevice = g.gpu, i.Device = g.device, i.QueueFamily = g.family, i.Queue = g.queue, i.DescriptorPool = g.pool;
  i.MinImageCount = g.min_images, i.ImageCount = g.wd.ImageCount, i.Allocator = g.alloc, i.CheckVkResultFn = vk;
  i.PipelineInfoMain.RenderPass = g.wd.RenderPass, i.PipelineInfoMain.Subpass = 0, i.PipelineInfoMain.MSAASamples = VK_SAMPLE_COUNT_1_BIT;
}
// 拆: 窗口的交换链 (连表面) → 描述符池 → 逻辑设备 → 实例
void close() {
  ImGui_ImplVulkanH_DestroyWindow(g.instance, g.device, &g.wd, g.alloc);
  vkDestroyDescriptorPool(g.device, g.pool, g.alloc);
  vkDestroyDevice(g.device, g.alloc);
  vkDestroyInstance(g.instance, g.alloc);
}
// 等在途的帧做完
void idle() { vk(vkDeviceWaitIdle(g.device)); }
// 帧缓冲随窗口: 过期或尺寸变了即重建交换链
void fit(GLFWwindow *window) {
  int w, h;
  glfwGetFramebufferSize(window, &w, &h);
  if (!g.stale && g.wd.Width == w && g.wd.Height == h)
    return;
  ImGui_ImplVulkan_SetMinImageCount(g.min_images);
  resize(w, h);
  g.wd.FrameIndex = 0;
  g.stale = false;
}

// 画: 取图 → 等该图的栅栏 → 录渲染通道 (清屏 + ImGui 图元) → 提交; 交换链过期 = 记 stale, 本帧不画
void draw(ImDrawData *data) {
  const ImGui_ImplVulkanH_FrameSemaphores &sem = g.wd.FrameSemaphores[g.wd.SemaphoreIndex];
  const VkResult got = vkAcquireNextImageKHR(g.device, g.wd.Swapchain, UINT64_MAX, sem.ImageAcquiredSemaphore, VK_NULL_HANDLE, &g.wd.FrameIndex);
  if (got == VK_ERROR_OUT_OF_DATE_KHR || got == VK_SUBOPTIMAL_KHR) {
    g.stale = true;
    return;
  }
  vk(got);
  ImGui_ImplVulkanH_Frame &fd = g.wd.Frames[g.wd.FrameIndex];
  vk(vkWaitForFences(g.device, 1, &fd.Fence, VK_TRUE, UINT64_MAX));
  vk(vkResetFences(g.device, 1, &fd.Fence));
  vk(vkResetCommandPool(g.device, fd.CommandPool, 0));
  VkCommandBufferBeginInfo bi = {};
  bi.sType = VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO;
  bi.flags = VK_COMMAND_BUFFER_USAGE_ONE_TIME_SUBMIT_BIT;
  vk(vkBeginCommandBuffer(fd.CommandBuffer, &bi));
  VkRenderPassBeginInfo rp = {};
  rp.sType = VK_STRUCTURE_TYPE_RENDER_PASS_BEGIN_INFO;
  rp.renderPass = g.wd.RenderPass;
  rp.framebuffer = fd.Framebuffer;
  rp.renderArea.extent.width = static_cast<uint32_t>(g.wd.Width);
  rp.renderArea.extent.height = static_cast<uint32_t>(g.wd.Height);
  rp.clearValueCount = 1;
  rp.pClearValues = &g.wd.ClearValue;
  vkCmdBeginRenderPass(fd.CommandBuffer, &rp, VK_SUBPASS_CONTENTS_INLINE);
  ImGui_ImplVulkan_RenderDrawData(data, fd.CommandBuffer);
  vkCmdEndRenderPass(fd.CommandBuffer);
  vk(vkEndCommandBuffer(fd.CommandBuffer));
  const VkPipelineStageFlags wait = VK_PIPELINE_STAGE_COLOR_ATTACHMENT_OUTPUT_BIT;
  VkSubmitInfo si = {};
  si.sType = VK_STRUCTURE_TYPE_SUBMIT_INFO;
  si.waitSemaphoreCount = 1;
  si.pWaitSemaphores = &sem.ImageAcquiredSemaphore;
  si.pWaitDstStageMask = &wait;
  si.commandBufferCount = 1;
  si.pCommandBuffers = &fd.CommandBuffer;
  si.signalSemaphoreCount = 1;
  si.pSignalSemaphores = &sem.RenderCompleteSemaphore;
  vk(vkQueueSubmit(g.queue, 1, &si, fd.Fence));
}
// 交换: 呈现本帧的图 (本帧没画 = 不呈现; 过期记 stale), 换下一组信号量
void swap(GLFWwindow *) {
  if (g.stale)
    return;
  const ImGui_ImplVulkanH_FrameSemaphores &sem = g.wd.FrameSemaphores[g.wd.SemaphoreIndex];
  VkPresentInfoKHR pi = {};
  pi.sType = VK_STRUCTURE_TYPE_PRESENT_INFO_KHR;
  pi.waitSemaphoreCount = 1;
  pi.pWaitSemaphores = &sem.RenderCompleteSemaphore;
  pi.swapchainCount = 1;
  pi.pSwapchains = &g.wd.Swapchain;
  pi.pImageIndices = &g.wd.FrameIndex;
  const VkResult put = vkQueuePresentKHR(g.queue, &pi);
  if (put == VK_ERROR_OUT_OF_DATE_KHR || put == VK_SUBOPTIMAL_KHR) {
    g.stale = true;
    return;
  }
  vk(put);
  g.wd.SemaphoreIndex = (g.wd.SemaphoreIndex + 1) % g.wd.SemaphoreCount;
}

} // namespace

void hint() {
  glfwWindowHint(GLFW_CLIENT_API, GLFW_NO_API);
}

void init(GLFWwindow *window, bool vsync) {
  open(window, vsync);
  ImGui_ImplGlfw_InitForVulkan(window, true);
  ImGui_ImplVulkan_Init(&g.info);
}

void begin(GLFWwindow *window) {
  fit(window);
  ImGui_ImplVulkan_NewFrame();
  ImGui_ImplGlfw_NewFrame();
}

void present(GLFWwindow *window, ImDrawData *data) {
  draw(data);
  swap(window);
}

void shutdown(GLFWwindow *) {
  idle();
  ImGui_ImplVulkan_Shutdown();
  ImGui_ImplGlfw_Shutdown();
  close();
}

} // namespace shell::gui::backend
