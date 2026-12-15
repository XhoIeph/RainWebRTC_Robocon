# C5_Router — ESP32-C5 独立 SoftAP

用于双板 RainBotRTC：两路 P4 摄像头和手机浏览器接入同一个 5 GHz SoftAP，由浏览器分别直连两块 P4。

```
C5 SoftAP（192.168.4.1，信道 149）
├── P4 A（静态 192.168.4.10）
├── P4 B（静态 192.168.4.11）
└── 手机/电脑（DHCP 192.168.4.4–192.168.4.9）
```

DHCP 地址池在 `main/main.c` 中显式设为 `.4–.9`，避开两块 P4 的静态地址。SoftAP 最多允许 4 个 STA 连接，池内 6 个租约地址足够覆盖现有拓扑。

| 参数 | 值 |
|---|---|
| SSID | `ROBOT_CAM` |
| 密码 | 开放网络 |
| 信道 | 149（5 GHz） |
| 国家码 | CN |
| AP IP | 192.168.4.1 |
| P4 A | 192.168.4.10（静态） |
| P4 B | 192.168.4.11（静态） |
| DHCP 池 | 192.168.4.4–192.168.4.9 |
| 最大 STA 数 | 4 |

## 构建

```powershell
Set-Location C5_Router
idf.py --preview -B ../build_c5_router set-target esp32c5
idf.py --preview -B ../build_c5_router `
  -D SDKCONFIG=../build_c5_router/sdkconfig `
  -D SDKCONFIG_DEFAULTS=sdkconfig.defaults build
```

浏览器连接 `ROBOT_CAM` 后，打开 `http://192.168.4.10` 或 `http://192.168.4.11`。页面固定显示物理机位 A（`.10`）和 B（`.11`），并同时连接本机与另一块板。
