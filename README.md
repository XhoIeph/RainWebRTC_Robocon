# RainWebRTC Robocon

ESP32-P4 + OV5647 的 H.264 WebRTC 图传工程，同一套源码提供单板默认版和双板 A/B 两个构建版本。

## 版本与网络

### 单板版（默认，课设使用）

```
P4 + 板载 C5 SoftAP：ROBOT_CAM，信道 149，192.168.4.1
└── 手机/电脑：DHCP 自动获取
```

- P4 输出单路 WebRTC，只提供物理机位 A。
- 网页打开 `http://192.168.4.1`，只显示 A，不连接第二机位。
- 不启动 CAM2、UDP 中继或 STA→C5 转发。

### 双板版（A / B）

```
独立 C5_Router SoftAP：ROBOT_CAM_DUAL，信道 149，192.168.4.1
├── P4 A（静态 192.168.4.10）— 机位 A
├── P4 B（静态 192.168.4.11）— 机位 B
└── 手机/电脑：DHCP 192.168.4.4–192.168.4.9
```

- 两块 P4 各自运行一路 WebRTC，浏览器直接连接两块板；板间不需要 UDP 中继。
- 网页按固定物理编号显示 A、B：A 始终是 `.10`，B 始终是 `.11`。
- 从 `.10` 或 `.11` 打开页面，都会同时连接本机和另一块板。
- C5 软 AP 最多连接 4 个 STA；DHCP 池 `.4–.9` 留有 6 个地址，不会分配到 P4 的 `.10/.11`。

## 视频格式

- 配置的 OV5647 模式为 MIPI RAW10 `1280×960`，当前 `esp_video` 未配置 ISP crop。
- `main.cpp` 通过 `VIDIOC_G_FMT` 回读实际格式并分配缓冲；WebRTC 初始化、编码器输入、H.264 SPS 和 peer metadata 使用同一组宽高。
- 默认编码配置：30 fps、6 Mbps，网页可调码率与 GOP。

## 构建

需要 ESP-IDF 5.5。下面的命令各自使用独立构建目录和 sdkconfig，不会改动根目录已有的 `sdkconfig`。

```powershell
# 单板（默认）
idf.py -B build_single -D SDKCONFIG=build_single/sdkconfig `
  -D SDKCONFIG_DEFAULTS=sdkconfig.defaults build

# 双板 A：192.168.4.10
idf.py -B build_dual_a -D SDKCONFIG=build_dual_a/sdkconfig `
  -D "SDKCONFIG_DEFAULTS=sdkconfig.defaults;sdkconfig.dual_a.defaults" build

# 双板 B：192.168.4.11
idf.py -B build_dual_b -D SDKCONFIG=build_dual_b/sdkconfig `
  -D "SDKCONFIG_DEFAULTS=sdkconfig.defaults;sdkconfig.dual_b.defaults" build
```

模式定义在 `main/Kconfig.projbuild`，也可以在 `idf.py menuconfig` 的 **RainBotRTC board configuration → Board mode** 中重新选择。

### C5 路由器（仅双板需要）

```powershell
Set-Location C5_Router
idf.py --preview -B ../build_c5_router `
  -D SDKCONFIG=../build_c5_router/sdkconfig set-target esp32c5
idf.py --preview -B ../build_c5_router `
  -D SDKCONFIG=../build_c5_router/sdkconfig `
  -D SDKCONFIG_DEFAULTS=sdkconfig.defaults build
```

## 硬件清单

| 器件 | 单板 | 双板 |
|---|---:|---:|
| ESP32-P4 + C5 核心板 | ×1 | ×2 |
| OV5647 MIPI-CSI 摄像头 | ×1 | ×2 |
| ESP32-C5 独立开发板（C5_Router） | — | ×1 |
| 5.8 GHz IPEX 天线 | ×1 | ×3 |
