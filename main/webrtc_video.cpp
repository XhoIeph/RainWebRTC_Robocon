/*
 * WebRTC Video Streaming (H.264 over DTLS-SRTP)
 * 
 * Architecture:
 *   Camera(ISP YUV420 O_UYY_E_VYY) �� H.264 HW Encoder �� esp_peer_send_video()
 *   �� DTLS-SRTP �� RTP/UDP �� Browser RTCPeerConnection
 * 
 * Signaling: HTTP SSE (ESP��Browser) + POST (Browser��ESP)
 */

#include <stdio.h>
#include <string.h>
#include <atomic>
#include <sys/param.h>
#include <sys/socket.h>
#include <errno.h>
#include <unistd.h>
#include <lwip/sockets.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "esp_http_server.h"
#include "esp_h264_enc_single_hw.h"
#include "esp_h264_enc_param_hw.h"
#include "esp_peer_default.h"
#include "cJSON.h"
#include <sys/ioctl.h>
#include <linux/videodev2.h>
#include "driver/uart.h"

#define TAG "WEBRTC"

/* ?? Configuration ??????????????????????????????????????????????? */
#define WEBRTC_DEFAULT_VIDEO_WIDTH   1280
#define WEBRTC_DEFAULT_VIDEO_HEIGHT   960
#define WEBRTC_VIDEO_FPS          30          // 30fps � buttery smooth
#define WEBRTC_VIDEO_GOP          15          // Keyframe every 0.5s at 30 fps
#define WEBRTC_VIDEO_BITRATE  (6 * 1024 * 1024)  // 6 Mbps � faster WiFi throughput
#define WEBRTC_VIDEO_QP_MIN       28          // Tighter compression for speed
#define WEBRTC_VIDEO_QP_MAX       35          // Motion scenes stay clean
#define WEBRTC_H264_MAX_SIZE  (2048 * 1024)  // 2MB � IDR frame headroom
#define WEBRTC_SSE_QUEUE_LEN      16        // Max pending messages in SSE queue (browser signaling)
#define WEBRTC_SSE_HEARTBEAT_MS  3000       // If no messages sent for this long, send heartbeat to keep connection alive

/* ���� Global State ������������������������������������������������������������������������ */
static esp_peer_handle_t    g_peer = NULL;
static esp_h264_enc_handle_t g_h264_enc = NULL;
static httpd_handle_t        g_httpd = NULL;
static QueueHandle_t         g_sse_queue = NULL;
static std::atomic_bool      g_peer_connected{false};
static std::atomic_bool      g_need_idr{false};  // Force IDR on new connection
static std::atomic_bool      g_sse_connected{false};
static bool                  g_sse_stopping = false;  // Suppresses queueing during teardown; guarded by g_sse_mutex
static SemaphoreHandle_t     g_sse_mutex = NULL;
static SemaphoreHandle_t     g_frame_sem = NULL;  // unused � kept for compat
static TaskHandle_t          g_peer_task = NULL;
static TaskHandle_t          g_encoder_task = NULL;
static SemaphoreHandle_t     g_frame_ready_sem = NULL;  // Camera -> encoder: frame published
static SemaphoreHandle_t     g_frame_done_sem = NULL;   // Encoder -> camera: raw YUV consumed
static int                   g_camera_fd = -1;      // Camera fd for V4L2 controls
static SemaphoreHandle_t     g_peer_mutex = NULL;           // guards g_peer + g_peer_active_ops
static SemaphoreHandle_t     g_peer_lifecycle_mutex = NULL; // serializes peer close/open/replace
static int                   g_peer_active_ops = 0;
static uint32_t              g_video_width = 0;
static uint32_t              g_video_height = 0;
// The vendor encoder locks bitrate updates, but not GOP or parameter reads.
static SemaphoreHandle_t     g_h264_runtime_mutex = NULL;

/* Single frame in flight between the camera callback and encoder task */
typedef struct {
    uint8_t  *yuv_data;
    size_t    yuv_len;
} frame_item_t;
static frame_item_t g_pending_frame;

/* H.264 output double-buffer (async send safety) */
static uint8_t              *g_h264_out[2] = {NULL, NULL};
static int                   g_h264_idx = 0;  // Toggle 0?1 each frame

/* Frame counter for FPS display */
static uint32_t g_frame_count = 0;
static int64_t  g_last_fps_time = 0;

/* ���� Forward Declarations ������������������������������������������������������������������������ */
static int peer_on_state(esp_peer_state_t state, void *ctx);
static int peer_on_msg(esp_peer_msg_t *msg, void *ctx);
static int peer_on_video_info(esp_peer_video_stream_info_t *info, void *ctx);
static esp_err_t webrtc_peer_reopen_locked(void);

/* The default esp_peer implementation runs callbacks from esp_peer_main_loop.
 * Callers hold a reference to the handle for the duration of a peer call;
 * g_peer_mutex is never held across peer calls, so callbacks cannot self-lock.
 */
static esp_peer_handle_t peer_acquire(void)
{
    esp_peer_handle_t peer = NULL;
    if (!g_peer_mutex) {
        return NULL;
    }
    xSemaphoreTake(g_peer_mutex, portMAX_DELAY);
    if (g_peer) {
        g_peer_active_ops++;
        peer = g_peer;
    }
    xSemaphoreGive(g_peer_mutex);
    return peer;
}

static void peer_release(void)
{
    xSemaphoreTake(g_peer_mutex, portMAX_DELAY);
    configASSERT(g_peer_active_ops > 0);
    g_peer_active_ops--;
    xSemaphoreGive(g_peer_mutex);
}

static bool peer_available(void)
{
    if (!g_peer_mutex) {
        return false;
    }
    xSemaphoreTake(g_peer_mutex, portMAX_DELAY);
    bool available = (g_peer != NULL);
    xSemaphoreGive(g_peer_mutex);
    return available;
}

/* Caller holds g_peer_lifecycle_mutex. Clearing g_peer prevents new users;
 * the old handle is closed only after every in-flight call has released it.
 */
static void peer_retire_current(void)
{
    xSemaphoreTake(g_peer_mutex, portMAX_DELAY);
    esp_peer_handle_t old_peer = g_peer;
    g_peer = NULL;
    g_peer_connected.store(false);
    xSemaphoreGive(g_peer_mutex);

    while (old_peer) {
        xSemaphoreTake(g_peer_mutex, portMAX_DELAY);
        int active_ops = g_peer_active_ops;
        xSemaphoreGive(g_peer_mutex);
        if (active_ops == 0) {
            break;
        }
        vTaskDelay(pdMS_TO_TICKS(5));
    }

    g_peer_connected.store(false);
    if (old_peer) {
        esp_peer_close(old_peer);
    }
}

static void peer_start_connection(void)
{
    esp_peer_handle_t peer = peer_acquire();
    if (!peer) {
        return;
    }
    esp_peer_new_connection(peer);
    peer_release();
}

/* ================================================================
 *  SSE (Server-Sent Events) for ESP��Browser signaling
 * ================================================================ */

static int sse_send(httpd_req_t *req, const char *data)
{
    int len = strlen(data) + strlen("data: ") + strlen("\n\n") + 1;
    char *buf = (char *)malloc(len);
    if (!buf) return -1;
    len = snprintf(buf, len, "data: %s\n\n", data);
    int ret = httpd_resp_send_chunk(req, buf, len);
    free(buf);
    return ret;
}

/* Caller holds g_sse_mutex. */
static void sse_drain_queue(void)
{
    char *msg = NULL;
    while (xQueueReceive(g_sse_queue, &msg, 0) == pdTRUE) {
        free(msg);
    }
}

static void sse_send_task(void *arg)
{
    httpd_req_t *req = (httpd_req_t *)arg;
    int64_t last_hb = esp_timer_get_time() / 1000;
    for (;;) {
        char *msg = NULL;
        if (xQueueReceive(g_sse_queue, &msg, pdMS_TO_TICKS(100)) == pdTRUE) {
            if (msg) {
                int ret = sse_send(req, msg);
                free(msg);
                if (ret != ESP_OK) break;
            }
        }
        // Heartbeat every WEBRTC_SSE_HEARTBEAT_MS
        int64_t now = esp_timer_get_time() / 1000;
        if (now - last_hb > WEBRTC_SSE_HEARTBEAT_MS) {
            last_hb = now;
            if (sse_send(req, "{\"type\":\"heartbeat\"}") != ESP_OK) break;
        }
    }

    xSemaphoreTake(g_sse_mutex, portMAX_DELAY);
    g_sse_stopping = true;
    sse_drain_queue();
    xSemaphoreGive(g_sse_mutex);

    httpd_req_async_handler_complete(req);

    // Only reset peer if it was NOT yet connected (in negotiation phase)
    // If already streaming, let it continue � SSE is just for signaling
    xSemaphoreTake(g_peer_lifecycle_mutex, portMAX_DELAY);
    if (!g_peer_connected.load()) {
        esp_peer_handle_t peer = peer_acquire();
        if (peer) {
            ESP_LOGI(TAG, "SSE disconnected during negotiation, resetting peer");
            esp_peer_disconnect(peer);
            peer_release();
        }
    } else if (peer_available()) {
        ESP_LOGI(TAG, "SSE disconnected but peer still connected (streaming continues)");
    }
    xSemaphoreGive(g_peer_lifecycle_mutex);

    xSemaphoreTake(g_sse_mutex, portMAX_DELAY);
    g_sse_connected.store(false);
    g_sse_stopping = false;
    xSemaphoreGive(g_sse_mutex);
    ESP_LOGI(TAG, "SSE task exited");
    vTaskDelete(NULL);
}

static esp_err_t sse_get_handler(httpd_req_t *req)
{
    // Debug: log client IP on every SSE attempt
    int sockfd = httpd_req_to_sockfd(req);
    char client_ip[16] = "?.?.?.?";
    if (sockfd >= 0) {
        struct sockaddr_storage addr;
        socklen_t addr_len = sizeof(addr);
        if (getpeername(sockfd, (struct sockaddr *)&addr, &addr_len) == 0) {
            if (addr.ss_family == AF_INET) {
                inet_ntop(AF_INET, &((struct sockaddr_in *)&addr)->sin_addr, client_ip, sizeof(client_ip));
            }
        }
    }
    ESP_LOGI(TAG, "SSE connect from %s (g_sse_connected=%d)", client_ip, (int)g_sse_connected.load());

    httpd_resp_set_type(req, "text/event-stream");
    httpd_resp_set_hdr(req, "Cache-Control", "no-cache");
    httpd_resp_set_hdr(req, "Connection", "keep-alive");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Origin", "*");

    httpd_req_t *async_req = NULL;
    xSemaphoreTake(g_sse_mutex, portMAX_DELAY);
    if (g_sse_connected.load()) {
        xSemaphoreGive(g_sse_mutex);
        sse_send(req, "{\"error\":\"Only one SSE connection allowed\"}");
        httpd_resp_send_chunk(req, NULL, 0);
        return ESP_OK;
    }
    g_sse_connected.store(true);
    g_sse_stopping = false;
    sse_drain_queue();
    xSemaphoreGive(g_sse_mutex);

    esp_err_t async_err = httpd_req_async_handler_begin(req, &async_req);
    if (async_err != ESP_OK || !async_req) {
        ESP_LOGE(TAG, "Async request begin failed: %s", esp_err_to_name(async_err));
        xSemaphoreTake(g_sse_mutex, portMAX_DELAY);
        g_sse_connected.store(false);
        xSemaphoreGive(g_sse_mutex);
        httpd_resp_send_err(req, HTTPD_500_INTERNAL_SERVER_ERROR, "Async request failed");
        return ESP_OK;
    }

    // If peer already streaming, tell browser to reuse existing connection
    // If not, tell browser to create a new peer and start negotiation
    if (peer_available() && g_peer_connected.load()) {
        async_err = sse_send(async_req, "{\"type\":\"status\",\"state\":\"connected\"}");
        ESP_LOGI(TAG, "SSE client connected, peer already streaming -- reusing");
    } else {
        async_err = sse_send(async_req, "{\"type\":\"connected\"}");
    }
    if (async_err != ESP_OK) {
        httpd_req_async_handler_complete(async_req);
        xSemaphoreTake(g_sse_mutex, portMAX_DELAY);
        g_sse_connected.store(false);
        xSemaphoreGive(g_sse_mutex);
        return ESP_FAIL;
    }

    if (xTaskCreate(sse_send_task, "sse_send", 4096, async_req, 5, NULL) != pdPASS) {
        ESP_LOGE(TAG, "Failed to create SSE task");
        httpd_resp_send_chunk(async_req, NULL, 0);
        httpd_req_async_handler_complete(async_req);
        xSemaphoreTake(g_sse_mutex, portMAX_DELAY);
        g_sse_connected.store(false);
        xSemaphoreGive(g_sse_mutex);
        return ESP_FAIL;
    }

    // Start or restart WebRTC when browser connects and peer isn't streaming
    static bool peer_first_connect = true;
    xSemaphoreTake(g_peer_lifecycle_mutex, portMAX_DELAY);
    if (peer_available() && !g_peer_connected.load()) {
        ESP_LOGI(TAG, "SSE client connected, starting WebRTC negotiation...");
        if (peer_first_connect) {
            // First connection: peer freshly created in webrtc_video_init, use directly
            peer_first_connect = false;
            peer_start_connection();
            ESP_LOGI(TAG, "First connection started -- waiting for browser answer...");
        } else {
            // Reconnect: close+reopen to clean stale state
            if (webrtc_peer_reopen_locked() == ESP_OK) {
                vTaskDelay(pdMS_TO_TICKS(50));
                peer_start_connection();
                ESP_LOGI(TAG, "Reconnect initiated -- waiting for browser answer...");
            } else {
                ESP_LOGE(TAG, "Peer reopen failed -- will retry on next SSE connect");
            }
        }
    }
    xSemaphoreGive(g_peer_lifecycle_mutex);
    return ESP_OK;
}

/* ================================================================
 *  POST /webrtc/signal �� Browser��ESP (SDP offer/answer, ICE candidates)
 * ================================================================ */

static esp_err_t signal_post_handler(httpd_req_t *req)
{
    httpd_resp_set_hdr(req, "Access-Control-Allow-Origin", "*");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Methods", "POST, OPTIONS");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Headers", "Content-Type");

    if (req->method == HTTP_OPTIONS) {
        httpd_resp_send(req, NULL, 0);
        return ESP_OK;
    }

    ESP_LOGI(TAG, "POST /signal len=%d", req->content_len);

    if (req->content_len > 16 * 1024) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Content too long");
        return ESP_OK;
    }

    char *buf = (char *)malloc(req->content_len + 1);
    if (!buf) {
        httpd_resp_send_err(req, HTTPD_500_INTERNAL_SERVER_ERROR, "No memory");
        return ESP_OK;
    }

    int total = 0;
    while (total < req->content_len) {
        int r = httpd_req_recv(req, buf + total, req->content_len - total);
        if (r <= 0) {
            if (r == HTTPD_SOCK_ERR_TIMEOUT) {
                httpd_resp_send_err(req, HTTPD_408_REQ_TIMEOUT, NULL);
                free(buf);
                return ESP_FAIL;
            }
            httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Receive failed");
            free(buf);
            return ESP_FAIL;
        }
        total += r;
    }
    buf[total] = '\0';

    cJSON *root = cJSON_Parse(buf);
    if (!root) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Invalid JSON");
        free(buf);
        return ESP_OK;
    }

    cJSON *type = cJSON_GetObjectItem(root, "type");
    if (!type || !type->valuestring) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Missing type");
        cJSON_Delete(root);
        free(buf);
        return ESP_OK;
    }

    esp_peer_msg_t msg = {};
    bool should_send = false;
    const char *relay_http_status = NULL;
    const char *relay_error = NULL;
    char *sdp_modified = NULL;  // Modified SDP (mDNS .local ? real IP)

    if (strcmp(type->valuestring, "offer") == 0 || strcmp(type->valuestring, "answer") == 0) {
        cJSON *sdp = cJSON_GetObjectItem(root, "sdp");
        if (!sdp || !sdp->valuestring) {
            httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Missing SDP");
            cJSON_Delete(root);
            free(buf);
            return ESP_OK;
        }

        // Get client IP for mDNS ? IP replacement
        // ESP DHCP assigns 192.168.4.2 as the first client address
        char client_ip[16] = {0};
        int sockfd = httpd_req_to_sockfd(req);
        if (sockfd >= 0) {
            struct sockaddr_storage addr;
            socklen_t addr_len = sizeof(addr);
            if (getpeername(sockfd, (struct sockaddr *)&addr, &addr_len) == 0) {
                if (addr.ss_family == AF_INET) {
                    struct sockaddr_in *addr_in = (struct sockaddr_in *)&addr;
                    inet_ntop(AF_INET, &addr_in->sin_addr, client_ip, sizeof(client_ip));
                }
            }
        }
        // Fallback: ESP DHCP always assigns 192.168.4.2 first
        if (!client_ip[0]) {
            strcpy(client_ip, "192.168.4.2");
            ESP_LOGW(TAG, "getpeername failed, using fallback IP: %s", client_ip);
        } else {
            ESP_LOGI(TAG, "Client IP: %s", client_ip);
        }

        // Make mutable copy of SDP; replace mDNS .local hostnames with real IP
        sdp_modified = strdup(sdp->valuestring);
        if (sdp_modified && client_ip[0]) {
            char *p = sdp_modified;
            while ((p = strstr(p, ".local")) != NULL) {
                // Find start of hostname (the mDNS name before .local)
                char *host_start = p;
                while (host_start > sdp_modified && host_start[-1] != ' ' && host_start[-1] != '\n' && host_start[-1] != '\r') {
                    host_start--;
                }
                // Find end of hostname+".local" (space or newline after .local)
                char *host_end = p + 6;  // after ".local"
                size_t tail_len = strlen(host_end);
                size_t ip_len = strlen(client_ip);
                // Overwrite hostname.local with IP, then shift tail
                memcpy(host_start, client_ip, ip_len);
                memmove(host_start + ip_len, host_end, tail_len + 1);  // +1 for null terminator
                p = host_start + ip_len;  // continue search right after the IP we just inserted
            }
        }

        msg.type = ESP_PEER_MSG_TYPE_SDP;
        msg.data = (uint8_t *)(sdp_modified ? sdp_modified : sdp->valuestring);
        msg.size = strlen((char *)msg.data);
        should_send = true;

        // Log browser's answer/offer for debugging
        ESP_LOGI(TAG, "=== Remote SDP (%s, %d bytes) ===", type->valuestring, msg.size);
        char *ans_copy = strdup((char *)msg.data);
        if (ans_copy) {
            char *save = NULL;
            char *line = strtok_r(ans_copy, "\r\n", &save);
            while (line) { ESP_LOGI(TAG, "  %s", line); line = strtok_r(NULL, "\r\n", &save); }
            free(ans_copy);
        }

        // Extract ICE candidates from (possibly modified) answer SDP
        if (strcmp(type->valuestring, "answer") == 0) {
            char *sdp_copy = strdup((char *)msg.data);
            if (sdp_copy) {
                char *save = NULL;
                char *line = strtok_r(sdp_copy, "\r\n", &save);
                while (line) {
                    if (strncmp(line, "a=candidate:", 12) == 0) {
                        esp_peer_msg_t cand_msg = {};
                        cand_msg.type = ESP_PEER_MSG_TYPE_CANDIDATE;
                        cand_msg.data = (uint8_t *)(line + 2); // strip "a="
                        cand_msg.size = strlen(line) - 2;
                        esp_peer_handle_t peer = peer_acquire();
                        if (!peer) {
                            relay_http_status = "503 Service Unavailable";
                            relay_error = "Peer unavailable";
                            break;
                        }
                        int ret = esp_peer_send_msg(peer, &cand_msg);
                        peer_release();
                        if (ret != ESP_PEER_ERR_NONE) {
                            ESP_LOGW(TAG, "esp_peer_send_msg candidate failed: %d", ret);
                            relay_http_status = "500 Internal Server Error";
                            relay_error = "Candidate relay failed";
                            break;
                        }
                    }
                    line = strtok_r(NULL, "\r\n", &save);
                }
                free(sdp_copy);
            }
        }
    } else if (strcmp(type->valuestring, "candidate") == 0) {
        cJSON *cand = cJSON_GetObjectItem(root, "candidate");
        if (!cand || !cand->valuestring) {
            httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Missing candidate");
            cJSON_Delete(root);
            free(buf);
            return ESP_OK;
        }
        msg.type = ESP_PEER_MSG_TYPE_CANDIDATE;
        msg.data = (uint8_t *)cand->valuestring;
        msg.size = strlen(cand->valuestring);
        should_send = true;
    } else if (strcmp(type->valuestring, "bye") == 0) {
        esp_peer_handle_t peer = peer_acquire();
        if (peer) {
            esp_peer_disconnect(peer);
            peer_release();
        }
        g_peer_connected.store(false);
    } else {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Unsupported message type");
        cJSON_Delete(root);
        free(buf);
        return ESP_OK;
    }

    if (should_send && relay_http_status == 0) {
        esp_peer_handle_t peer = peer_acquire();
        if (!peer) {
            relay_http_status = "503 Service Unavailable";
            relay_error = "Peer unavailable";
        } else {
            int ret = esp_peer_send_msg(peer, &msg);
            peer_release();
            if (ret != ESP_PEER_ERR_NONE) {
                ESP_LOGW(TAG, "esp_peer_send_msg failed: %d", ret);
                relay_http_status = "500 Internal Server Error";
                relay_error = "Signaling relay failed";
            }
        }
    }

    if (relay_http_status != 0) {
        httpd_resp_send_custom_err(req, relay_http_status, relay_error);
        cJSON_Delete(root);
        free(buf);
        if (sdp_modified) free(sdp_modified);
        return ESP_OK;
    }

    httpd_resp_sendstr(req, "OK");
    cJSON_Delete(root);
    free(buf);
    if (sdp_modified) free(sdp_modified);
    return ESP_OK;
}

/* ================================================================
 *  Push SDP/Candidate to browser via SSE queue
 * ================================================================ */

static void sse_push_json(const char *json)
{
    xSemaphoreTake(g_sse_mutex, portMAX_DELAY);
    if (g_sse_connected.load() && !g_sse_stopping && g_sse_queue) {
        char *cpy = strdup(json);
        if (cpy && xQueueSend(g_sse_queue, &cpy, 0) != pdTRUE) {
            free(cpy);
        }
    }
    xSemaphoreGive(g_sse_mutex);
}

static void sse_push_sdp(const char *sdp)
{
    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "offer");  // ESP is controlling: sends offer
    cJSON_AddStringToObject(root, "sdp", sdp);
    char *json = cJSON_PrintUnformatted(root);
    if (json) {
        sse_push_json(json);
        free(json);
    }
    cJSON_Delete(root);
}

static void sse_push_candidate(const char *candidate)
{
    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "candidate");
    cJSON_AddStringToObject(root, "candidate", candidate);
    char *json = cJSON_PrintUnformatted(root);
    if (json) {
        sse_push_json(json);
        free(json);
    }
    cJSON_Delete(root);
}

/* ================================================================
 *  esp_peer Callbacks
 * ================================================================ */

static int peer_on_state(esp_peer_state_t state, void *ctx)
{
    ESP_LOGI(TAG, "Peer state: %d", (int)state);
    switch (state) {
    case ESP_PEER_STATE_CONNECTED:
        g_peer_connected.store(true);
        g_need_idr.store(true);  // Force IDR for new connection decode start
        ESP_LOGI(TAG, "=== WebRTC CONNECTED - video streaming ===");
        break;
    case ESP_PEER_STATE_DISCONNECTED:
    case ESP_PEER_STATE_CONNECT_FAILED:
        g_peer_connected.store(false);
        ESP_LOGI(TAG, "=== WebRTC %s ===",
            state == ESP_PEER_STATE_DISCONNECTED ? "DISCONNECTED" : "CONNECT FAILED");
        // Let browser re-trigger reconnect via SSE � don't auto-reconnect here
        break;
    default:
        break;
    }
    return 0;
}

static const char *h264_profile_level_id(uint32_t width, uint32_t height)
{
    static const struct {
        uint32_t max_mbps;
        uint32_t max_fs;
        uint8_t level;
    } levels[] = {
        {   11880,   396, 20 },
        {   19800,   792, 21 },
        {   20250,  1620, 22 },
        {   40500,  1620, 30 },
        {  108000,  3600, 31 },
        {  216000,  5120, 32 },
        {  245760,  8192, 41 },
        {  522240,  8704, 42 },
        {  589824, 22080, 50 },
    };
    uint32_t frame_mbs = ((width + 15) / 16) * ((height + 15) / 16);
    uint32_t mbps = frame_mbs * WEBRTC_VIDEO_FPS;
    uint8_t level = 50;
    for (size_t i = 0; i < sizeof(levels) / sizeof(levels[0]); i++) {
        if (mbps <= levels[i].max_mbps && frame_mbs <= levels[i].max_fs) {
            level = levels[i].level;
            break;
        }
    }
    static const char hex[] = "0123456789abcdef";
    static char id[7];
    id[0] = '4';
    id[1] = '2';
    id[2] = 'e';
    id[3] = '0';
    id[4] = hex[level >> 4];
    id[5] = hex[level & 0x0f];
    id[6] = '\0';
    return id;
}

static int peer_on_msg(esp_peer_msg_t *msg, void *ctx)
{
    if (!msg || !g_sse_connected.load()) return 0;

    if (msg->type == ESP_PEER_MSG_TYPE_SDP) {
        // Make a mutable copy for modification
        char *sdp_mod = strndup((char *)msg->data, msg->size);
        if (!sdp_mod) return 0;

        // Keep SDP's profile-level-id aligned with the encoder's Constrained
        // Baseline SPS for the actual V4L2 frame size and frame rate.
        const char *profile_level_id = h264_profile_level_id(g_video_width, g_video_height);
        char *pos = sdp_mod;
        while ((pos = strstr(pos, "profile-level-id=")) != NULL) {
            char *value = pos + strlen("profile-level-id=");
            bool is_hex = true;
            for (int i = 0; i < 6; i++) {
                char c = value[i];
                if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
                    is_hex = false;
                    break;
                }
            }
            if (is_hex) {
                memcpy(value, profile_level_id, 6);
            }
            pos = value + 6;
        }

        // Log full SDP (possibly modified)
        char *sdp_log = strdup(sdp_mod);
        if (sdp_log) {
            ESP_LOGI(TAG, "=== SDP (%d bytes) ===", msg->size);
            char *save = NULL;
            char *line = strtok_r(sdp_log, "\r\n", &save);
            while (line) {
                ESP_LOGI(TAG, "%s", line);
                line = strtok_r(NULL, "\r\n", &save);
            }
            free(sdp_log);
        }
        // Send (possibly modified) SDP to browser via SSE
        sse_push_sdp(sdp_mod);
        free(sdp_mod);
    } else if (msg->type == ESP_PEER_MSG_TYPE_CANDIDATE) {
        ESP_LOGI(TAG, "ICE candidate: %.*s", msg->size, (char *)msg->data);
        sse_push_candidate((char *)msg->data);
    }
    return 0;
}

static int peer_on_video_info(esp_peer_video_stream_info_t *info, void *ctx)
{
    ESP_LOGI(TAG, "Video info: %dx%d codec=%d", info->width, info->height, (int)info->codec);
    return 0;
}

/* ================================================================
 *  Peer Connection Setup
 * ================================================================ */

static void peer_task(void *arg)
{
    ESP_LOGI(TAG, "Peer task started");
    while (1) {
        esp_peer_handle_t peer = peer_acquire();
        if (peer) {
            esp_peer_main_loop(peer);
            peer_release();
        }
        vTaskDelay(pdMS_TO_TICKS(10));
    }
}

static esp_err_t webrtc_peer_init(void)
{
    // Pre-generate DTLS certificate (takes ~2 seconds, do once)
    esp_peer_pre_generate_cert();

    esp_peer_default_cfg_t extra = {};
    extra.agent_recv_timeout = 1000;
    extra.rtp_cfg.send_pool_size = 512 * 1024;
    extra.rtp_cfg.send_queue_num = 128;
    extra.alive_binding_retries = 10;
    extra.ice_use_lite_mode = true;

    esp_peer_cfg_t cfg = {
        .role = ESP_PEER_ROLE_CONTROLLING,
        .audio_info = {
            .codec = ESP_PEER_AUDIO_CODEC_G711A,
            .sample_rate = 8000,
            .channel = 1,
        },
        .video_info = {
            .codec = ESP_PEER_VIDEO_CODEC_H264,
            .width = (int)g_video_width,
            .height = (int)g_video_height,
            .fps = WEBRTC_VIDEO_FPS,
        },
        .audio_dir = ESP_PEER_MEDIA_DIR_SEND_ONLY,
        .video_dir = ESP_PEER_MEDIA_DIR_SEND_ONLY,
        .no_auto_reconnect = true,
        .enable_data_channel = false,
        .extra_cfg = &extra,
        .extra_size = sizeof(extra),
        .ctx = NULL,
        .on_state = peer_on_state,
        .on_msg = peer_on_msg,
        .on_video_info = peer_on_video_info,
    };

    esp_peer_handle_t peer = NULL;
    xSemaphoreTake(g_peer_lifecycle_mutex, portMAX_DELAY);
    int ret = esp_peer_open(&cfg, esp_peer_get_default_impl(), &peer);
    if (ret == ESP_PEER_ERR_NONE) {
        xSemaphoreTake(g_peer_mutex, portMAX_DELAY);
        g_peer = peer;
        xSemaphoreGive(g_peer_mutex);
    }
    xSemaphoreGive(g_peer_lifecycle_mutex);
    if (ret != ESP_PEER_ERR_NONE) {
        ESP_LOGE(TAG, "esp_peer_open failed: %d", ret);
        return ESP_FAIL;
    }

    // Create peer task on CPU0 (shares core with WiFi/lwIP, priority 12)
    if (xTaskCreatePinnedToCore(peer_task, "webrtc_peer", 8192, NULL, 12, &g_peer_task, 0) != pdPASS) {
        ESP_LOGE(TAG, "Failed to create peer task");
        xSemaphoreTake(g_peer_lifecycle_mutex, portMAX_DELAY);
        peer_retire_current();
        xSemaphoreGive(g_peer_lifecycle_mutex);
        return ESP_FAIL;
    }

    ESP_LOGI(TAG, "WebRTC peer initialized");
    return ESP_OK;
}

/* Re-open peer without creating duplicate task (for auto-reconnect) */
/* Caller holds g_peer_lifecycle_mutex. */
static esp_err_t webrtc_peer_reopen_locked(void)
{
    esp_peer_default_cfg_t default_cfg = {
        .agent_recv_timeout = 500,
        .rtp_cfg = {
            .audio_recv_jitter = { .cache_size = 1024 },
            .video_recv_jitter = { .cache_size = 1024 },
            .send_pool_size = 512 * 1024,
            .send_queue_num = 128,
        },
        .alive_binding_retries = 10,
        .ice_use_lite_mode = true,
    };

    esp_peer_cfg_t cfg = {
        .role = ESP_PEER_ROLE_CONTROLLING,
        .audio_info = { .codec = ESP_PEER_AUDIO_CODEC_G711A, .sample_rate = 8000, .channel = 1 },
        .video_info = { .codec = ESP_PEER_VIDEO_CODEC_H264, .width = (int)g_video_width, .height = (int)g_video_height, .fps = WEBRTC_VIDEO_FPS },
        .audio_dir = ESP_PEER_MEDIA_DIR_SEND_ONLY,
        .video_dir = ESP_PEER_MEDIA_DIR_SEND_ONLY,
        .no_auto_reconnect = true,
        .enable_data_channel = false,
        .extra_cfg = &default_cfg,
        .extra_size = sizeof(esp_peer_default_cfg_t),
        .ctx = NULL,
        .on_state = peer_on_state,
        .on_msg = peer_on_msg,
        .on_video_info = peer_on_video_info,
    };

    peer_retire_current();
    vTaskDelay(pdMS_TO_TICKS(100));

    esp_peer_handle_t peer = NULL;
    int ret = esp_peer_open(&cfg, esp_peer_get_default_impl(), &peer);
    if (ret != ESP_PEER_ERR_NONE) {
        ESP_LOGE(TAG, "Peer reopen failed: %d", ret);
        return ESP_FAIL;
    }
    xSemaphoreTake(g_peer_mutex, portMAX_DELAY);
    g_peer = peer;
    xSemaphoreGive(g_peer_mutex);
    ESP_LOGI(TAG, "Peer reopened � existing task will pick it up");
    return ESP_OK;
}

/* ================================================================
 *  H.264 Hardware Encoder Setup
 * ================================================================ */

static esp_err_t h264_encoder_init(void)
{
    esp_h264_enc_cfg_hw_t cfg = {
        .pic_type = ESP_H264_RAW_FMT_O_UYY_E_VYY,
        .gop = WEBRTC_VIDEO_GOP,
        .fps = WEBRTC_VIDEO_FPS,
        .res = {
            .width = (uint16_t)g_video_width,
            .height = (uint16_t)g_video_height,
        },
        .rc = {
            .bitrate = WEBRTC_VIDEO_BITRATE,
            .qp_min = WEBRTC_VIDEO_QP_MIN,
            .qp_max = WEBRTC_VIDEO_QP_MAX,
        },
    };

    g_h264_runtime_mutex = xSemaphoreCreateMutex();
    if (!g_h264_runtime_mutex) {
        ESP_LOGE(TAG, "H.264 runtime mutex create failed");
        return ESP_FAIL;
    }

    esp_h264_err_t ret = esp_h264_enc_hw_new(&cfg, &g_h264_enc);
    if (ret != ESP_H264_ERR_OK) {
        ESP_LOGE(TAG, "H.264 encoder create failed: %d", ret);
        vSemaphoreDelete(g_h264_runtime_mutex);
        g_h264_runtime_mutex = NULL;
        return ESP_FAIL;
    }

    ret = esp_h264_enc_open(g_h264_enc);
    if (ret != ESP_H264_ERR_OK) {
        ESP_LOGE(TAG, "H.264 encoder open failed: %d", ret);
        esp_h264_enc_del(g_h264_enc);
        g_h264_enc = NULL;
        vSemaphoreDelete(g_h264_runtime_mutex);
        g_h264_runtime_mutex = NULL;
        return ESP_FAIL;
    }

    // Allocate TWO output buffers (128-byte aligned, true double-buffering)
    // This prevents async send from overwriting buffer while in use
    for (int i = 0; i < 2; i++) {
        g_h264_out[i] = (uint8_t *)heap_caps_aligned_alloc(128, WEBRTC_H264_MAX_SIZE,
            MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
        if (!g_h264_out[i]) {
            ESP_LOGE(TAG, "H.264 output buffer[%d] alloc failed", i);
            return ESP_FAIL;
        }
    }

    ESP_LOGI(TAG, "H.264 encoder ready (%" PRIu32 "x%" PRIu32 " @%dfps, %dkbps)",
        g_video_width, g_video_height,
        WEBRTC_VIDEO_FPS, (int)(WEBRTC_VIDEO_BITRATE / 1024));
    return ESP_OK;
}

/* ================================================================
 *  Frame Callback �� called from camera task with YUV420 frame
 * ================================================================ */

void webrtc_on_yuv_frame(const uint8_t *yuv_data, uint32_t width, uint32_t height, size_t yuv_len)
{
    if (!g_frame_ready_sem || !g_frame_done_sem) return;
    if (!g_peer_connected.load()) return;
    if (width != g_video_width || height != g_video_height) {
        static bool logged_size_mismatch = false;
        if (!logged_size_mismatch) {
            ESP_LOGE(TAG, "Camera frame size %" PRIu32 "x%" PRIu32
                " does not match encoder %" PRIu32 "x%" PRIu32,
                width, height, g_video_width, g_video_height);
            logged_size_mismatch = true;
        }
        return;
    }

    // app_video.c returns the V4L2 buffer to the driver immediately after this
    // callback returns, so keep the callback blocked until the encoder has
    // finished reading the raw YUV frame.
    g_pending_frame.yuv_data = (uint8_t *)yuv_data;
    g_pending_frame.yuv_len = yuv_len;
    xSemaphoreGive(g_frame_ready_sem);

    if (xSemaphoreTake(g_frame_done_sem, pdMS_TO_TICKS(1000)) != pdTRUE) {
        ESP_LOGW(TAG, "Encoder held camera frame for over 1s");
        // Returning early here would hand the buffer back to V4L2 while the
        // encoder may still be reading it.
        xSemaphoreTake(g_frame_done_sem, portMAX_DELAY);
    }
}

/* Dedicated encoder task: consumes one camera frame at a time */
static void encoder_task(void *arg)
{
    static bool first_send_logged = false;

    while (1) {
        if (xSemaphoreTake(g_frame_ready_sem, portMAX_DELAY) != pdTRUE) {
            continue;
        }
        frame_item_t item = g_pending_frame;

        if (!g_peer_connected.load() || !g_h264_enc || !g_h264_out[0]) {
            xSemaphoreGive(g_frame_done_sem);
            continue;
        }

        // Double-buffer toggle
        int idx = g_h264_idx;
        g_h264_idx ^= 1;

        // Encode
        esp_h264_enc_in_frame_t in_frame = {
            .raw_data = { .buffer = item.yuv_data, .len = (uint32_t)item.yuv_len },
            .pts = (uint32_t)(esp_timer_get_time() / 1000),
        };
        esp_h264_enc_out_frame_t out_frame = {
            .raw_data = { .buffer = g_h264_out[idx], .len = WEBRTC_H264_MAX_SIZE },
        };

        xSemaphoreTake(g_h264_runtime_mutex, portMAX_DELAY);
        esp_h264_err_t ret = esp_h264_enc_process(g_h264_enc, &in_frame, &out_frame);
        xSemaphoreGive(g_h264_runtime_mutex);
        // The encoder no longer reads item.yuv_data after process() returns.
        // Release the camera buffer before type checks and network send.
        xSemaphoreGive(g_frame_done_sem);
        if (ret != ESP_H264_ERR_OK) {
            if (ret != ESP_H264_ERR_TIMEOUT) {
                ESP_LOGW(TAG, "H.264 encode error: %d", ret);
            }
            continue;
        }

        // Wait for IDR on new connection (browser cannot decode P-frames without a reference).
        if (out_frame.frame_type == ESP_H264_FRAME_TYPE_IDR) {
            g_need_idr.store(false);
        } else if (g_need_idr.load()) {
            continue;
        }

        // Send
        if (g_peer_connected.load() && out_frame.length > 0) {
            esp_peer_video_frame_t vf = {
                .pts = out_frame.pts,
                .data = out_frame.raw_data.buffer,
                .size = (int)out_frame.length,
            };
            esp_peer_handle_t peer = peer_acquire();
            if (peer) {
                int sr = esp_peer_send_video(peer, &vf);
                peer_release();
                if (sr == ESP_PEER_ERR_WOULD_BLOCK) {
                    // Drop silently
                } else if (sr != ESP_PEER_ERR_NONE) {
                    if (!first_send_logged)
                        ESP_LOGW(TAG, "Send err: %d", sr);
                } else if (!first_send_logged) {
                    ESP_LOGI(TAG, "First video frame sent: %d B, type=%s",
                        (int)out_frame.length,
                        out_frame.frame_type == ESP_H264_FRAME_TYPE_IDR ? "IDR" : "P");
                    first_send_logged = true;
                }
            }
        }

        // FPS stats
        g_frame_count++;
        int64_t now = esp_timer_get_time();
        if (g_last_fps_time == 0) g_last_fps_time = now;
        if (now - g_last_fps_time >= 5000000) {
            float fps = (float)g_frame_count * 1000000.0f / (float)(now - g_last_fps_time);
            ESP_LOGI(TAG, "WebRTC: %.1f fps, H.264: %u B, type=%s",
                fps, (unsigned)out_frame.length,
                out_frame.frame_type == ESP_H264_FRAME_TYPE_IDR ? "IDR" :
                out_frame.frame_type == ESP_H264_FRAME_TYPE_I ? "I" : "P");
            g_frame_count = 0;
            g_last_fps_time = now;
        }
    }
}

/* ================================================================
 *  Camera V4L2 Control Helpers (OV5647 sensor via ioctl)
 *  ?? Only V4L2_CID_EXPOSURE_ABSOLUTE SET is confirmed working.
 *  ?? Most GET / other CIDs fail on this sensor; we cache SET values.
 * ================================================================ */

/* Cached control values (sensor GET fails for most CIDs after stream starts) */
typedef struct {
    const char *name;
    uint32_t    cid;
    const char *desc;
    int32_t     cached;       // Last known value
    bool        set_works;    // Confirmed SET works
    int32_t     min_val;
    int32_t     max_val;
    int32_t     step;
} camera_ctrl_t;

static camera_ctrl_t g_ctrls[] = {
    {"exposure",   V4L2_CID_EXPOSURE_ABSOLUTE, "Exposure (x100us)", 5,  true,  1,   50, 1},       //
};
#define NUM_CTRLS (sizeof(g_ctrls) / sizeof(g_ctrls[0]))

/* Find control by name */
static camera_ctrl_t *ctrl_find(const char *name)
{
    for (int i = 0; i < (int)NUM_CTRLS; i++) {
        if (strcmp(g_ctrls[i].name, name) == 0) return &g_ctrls[i];
    }
    return NULL;
}

/* Set a single V4L2 control (quietly probe on first use) */
static esp_err_t camera_ctrl_set(camera_ctrl_t *c, int32_t value)
{
    if (g_camera_fd < 0) return ESP_ERR_INVALID_STATE;

    struct v4l2_ext_controls ctrls = {};
    struct v4l2_ext_control ctrl  = {};
    ctrls.ctrl_class = V4L2_CTRL_CLASS_USER;
    ctrls.count      = 1;
    ctrls.controls   = &ctrl;
    ctrl.id          = c->cid;
    ctrl.value       = value;

    if (ioctl(g_camera_fd, VIDIOC_S_EXT_CTRLS, &ctrls) != 0) {
        if (c->set_works) {
            // Was working before � now failing, warn
            ESP_LOGW(TAG, "cam ctrl SET %s val=%ld FAILED errno=%d", c->name, (long)value, errno);
        }
        // First failure is silent � we just mark it unavailable
        c->set_works = false;
        return ESP_FAIL;
    }
    c->set_works = true;
    c->cached = value;
    ESP_LOGI(TAG, "Cam: %s = %ld OK", c->name, (long)value);
    return ESP_OK;
}

/* ?? POST /camera/control ?? */
static esp_err_t camera_control_post_handler(httpd_req_t *req)
{
    httpd_resp_set_hdr(req, "Access-Control-Allow-Origin", "*");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Methods", "POST, OPTIONS");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Headers", "Content-Type");

    if (req->method == HTTP_OPTIONS) {
        httpd_resp_send(req, NULL, 0);
        return ESP_OK;
    }

    char buf[512];
    if (req->content_len > sizeof(buf) - 1) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Too long");
        return ESP_OK;
    }

    int total = 0;
    while (total < req->content_len) {
        int r = httpd_req_recv(req, buf + total, req->content_len - total);
        if (r <= 0) {
            if (r == HTTPD_SOCK_ERR_TIMEOUT) {
                httpd_resp_send_err(req, HTTPD_408_REQ_TIMEOUT, NULL);
            }
            return ESP_FAIL;
        }
        total += r;
    }
    buf[total] = '\0';

    cJSON *root = cJSON_Parse(buf);
    if (!root) { httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Bad JSON"); return ESP_OK; }

    cJSON *cid_j = cJSON_GetObjectItem(root, "cid");
    cJSON *val_j = cJSON_GetObjectItem(root, "value");
    if (!cid_j || !cid_j->valuestring || !val_j) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Need cid+value");
        cJSON_Delete(root); return ESP_OK;
    }

    camera_ctrl_t *c = ctrl_find(cid_j->valuestring);
    if (!c) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Unknown cid");
        cJSON_Delete(root); return ESP_OK;
    }

    int32_t value = (int32_t)(val_j->valuedouble);
    // Clamp to range
    if (value < c->min_val) value = c->min_val;
    if (value > c->max_val) value = c->max_val;

    esp_err_t ret = camera_ctrl_set(c, value);

    cJSON *resp = cJSON_CreateObject();
    cJSON_AddStringToObject(resp, "result", (ret == ESP_OK) ? "ok" : (c->set_works ? "ioerr" : "unsupported"));
    cJSON_AddStringToObject(resp, "cid", c->name);
    cJSON_AddNumberToObject(resp, "value", (ret == ESP_OK) ? value : c->cached);
    char *js = cJSON_PrintUnformatted(resp);
    if (js) { httpd_resp_sendstr(req, js); free(js); }
    cJSON_Delete(resp);
    cJSON_Delete(root);
    return ESP_OK;
}

/* ?? GET /camera/status ?? */
static esp_err_t camera_status_get_handler(httpd_req_t *req)
{
    httpd_resp_set_hdr(req, "Access-Control-Allow-Origin", "*");
    httpd_resp_set_type(req, "application/json; charset=utf-8");

    cJSON *root = cJSON_CreateObject();
    cJSON *arr  = cJSON_CreateArray();

    for (int i = 0; i < (int)NUM_CTRLS; i++) {
        camera_ctrl_t *c = &g_ctrls[i];
        cJSON *item = cJSON_CreateObject();
        cJSON_AddStringToObject(item, "cid", c->name);
        cJSON_AddStringToObject(item, "desc", c->desc);
        cJSON_AddNumberToObject(item, "value", c->cached);
        cJSON_AddNumberToObject(item, "min", c->min_val);
        cJSON_AddNumberToObject(item, "max", c->max_val);
        cJSON_AddNumberToObject(item, "step", c->step);
        cJSON_AddStringToObject(item, "status", c->set_works ? "rw" : "ro");  // ro = untested/unsupported
        cJSON_AddItemToArray(arr, item);
    }

    cJSON_AddItemToObject(root, "controls", arr);
    cJSON_AddStringToObject(root, "camera", "OV5647");

    char *js = cJSON_PrintUnformatted(root);
    if (js) { httpd_resp_sendstr(req, js); free(js); }
    cJSON_Delete(root);
    return ESP_OK;
}

/* ?? POST /encoder/control ?? bitrate/gop/force_idr ?? */
static esp_err_t encoder_control_post_handler(httpd_req_t *req)
{
    httpd_resp_set_hdr(req, "Access-Control-Allow-Origin", "*");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Methods", "POST, OPTIONS");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Headers", "Content-Type");

    if (req->method == HTTP_OPTIONS) {
        httpd_resp_send(req, NULL, 0);
        return ESP_OK;
    }

    char buf[256];
    if (req->content_len > sizeof(buf) - 1) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Too long");
        return ESP_OK;
    }

    int total = 0;
    while (total < req->content_len) {
        int r = httpd_req_recv(req, buf + total, req->content_len - total);
        if (r <= 0) {
            if (r == HTTPD_SOCK_ERR_TIMEOUT) {
                httpd_resp_send_err(req, HTTPD_408_REQ_TIMEOUT, NULL);
            }
            return ESP_FAIL;
        }
        total += r;
    }
    buf[total] = '\0';

    cJSON *root = cJSON_Parse(buf);
    if (!root) { httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Bad JSON"); return ESP_OK; }

    cJSON *cmd_j = cJSON_GetObjectItem(root, "cmd");
    cJSON *val_j = cJSON_GetObjectItem(root, "value");
    if (!cmd_j || !cmd_j->valuestring) {
        httpd_resp_send_err(req, HTTPD_400_BAD_REQUEST, "Need cmd");
        cJSON_Delete(root); return ESP_OK;
    }

    const char *cmd = cmd_j->valuestring;
    cJSON *resp = cJSON_CreateObject();
    cJSON_AddStringToObject(resp, "cmd", cmd);

    if (strcmp(cmd, "force_idr") == 0) {
        bool applied = false;
        if (g_h264_enc) {
            xSemaphoreTake(g_h264_runtime_mutex, portMAX_DELAY);
            esp_h264_enc_param_hw_handle_t param_hw = NULL;
            if (esp_h264_enc_hw_get_param_hd(g_h264_enc, &param_hw) == ESP_H264_ERR_OK && param_hw) {
                applied = esp_h264_enc_force_idr((esp_h264_enc_param_handle_t)param_hw) == ESP_H264_ERR_OK;
                if (applied) {
                    g_need_idr.store(true);
                }
            }
            xSemaphoreGive(g_h264_runtime_mutex);
        }
        if (applied) {
            cJSON_AddStringToObject(resp, "result", "ok");
            ESP_LOGI(TAG, "Encoder: forced IDR");
        } else {
            cJSON_AddStringToObject(resp, "result", "error");
            cJSON_AddStringToObject(resp, "msg", "encoder not ready");
        }
    } else if (strcmp(cmd, "bitrate") == 0 && val_j) {
        int bitrate = (int)(val_j->valuedouble);
        if (bitrate < 500000) bitrate = 500000;
        if (bitrate > 15000000) bitrate = 15000000;
        bool applied = false;
        if (g_h264_enc) {
            xSemaphoreTake(g_h264_runtime_mutex, portMAX_DELAY);
            esp_h264_enc_param_hw_handle_t param_hw = NULL;
            if (esp_h264_enc_hw_get_param_hd(g_h264_enc, &param_hw) == ESP_H264_ERR_OK && param_hw) {
                applied = esp_h264_enc_set_bitrate((esp_h264_enc_param_handle_t)param_hw, bitrate) == ESP_H264_ERR_OK;
            }
            xSemaphoreGive(g_h264_runtime_mutex);
        }
        if (applied) {
            cJSON_AddStringToObject(resp, "result", "ok");
            ESP_LOGI(TAG, "Encoder: bitrate set to %d bps", bitrate);
        } else {
            cJSON_AddStringToObject(resp, "result", "error");
            cJSON_AddStringToObject(resp, "msg", "encoder not ready");
        }
        cJSON_AddNumberToObject(resp, "value", bitrate);
    } else if (strcmp(cmd, "gop") == 0 && val_j) {
        int gop = (int)(val_j->valuedouble);
        if (gop < 1) gop = 1;
        if (gop > 255) gop = 255;
        bool applied = false;
        if (g_h264_enc) {
            xSemaphoreTake(g_h264_runtime_mutex, portMAX_DELAY);
            esp_h264_enc_param_hw_handle_t param_hw = NULL;
            if (esp_h264_enc_hw_get_param_hd(g_h264_enc, &param_hw) == ESP_H264_ERR_OK && param_hw) {
                applied = esp_h264_enc_set_gop((esp_h264_enc_param_handle_t)param_hw, (uint8_t)gop) == ESP_H264_ERR_OK;
            }
            xSemaphoreGive(g_h264_runtime_mutex);
        }
        if (applied) {
            cJSON_AddStringToObject(resp, "result", "ok");
            ESP_LOGI(TAG, "Encoder: GOP set to %d", gop);
        } else {
            cJSON_AddStringToObject(resp, "result", "error");
            cJSON_AddStringToObject(resp, "msg", "encoder not ready");
        }
        cJSON_AddNumberToObject(resp, "value", gop);
    } else {
        cJSON_AddStringToObject(resp, "result", "error");
        cJSON_AddStringToObject(resp, "msg", "unknown cmd");
    }

    char *js = cJSON_PrintUnformatted(resp);
    if (js) { httpd_resp_sendstr(req, js); free(js); }
    cJSON_Delete(resp);
    cJSON_Delete(root);
    return ESP_OK;
}

/* ?? GET /encoder/status ?? current bitrate/gop/fps ?? */
static esp_err_t encoder_status_get_handler(httpd_req_t *req)
{
    httpd_resp_set_hdr(req, "Access-Control-Allow-Origin", "*");
    httpd_resp_set_type(req, "application/json; charset=utf-8");

    bool encoder_ready = g_h264_enc != NULL;
    bool has_params = false;
    uint32_t bitrate = 0;
    uint8_t gop = 0;
    uint8_t fps = 0;
    uint32_t width = g_video_width;
    uint32_t height = g_video_height;
    if (encoder_ready) {
        xSemaphoreTake(g_h264_runtime_mutex, portMAX_DELAY);
        esp_h264_enc_param_hw_handle_t param_hw = NULL;
        if (esp_h264_enc_hw_get_param_hd(g_h264_enc, &param_hw) == ESP_H264_ERR_OK && param_hw) {
            esp_h264_enc_param_handle_t param = (esp_h264_enc_param_handle_t)param_hw;
            esp_h264_enc_get_bitrate(param, &bitrate);
            esp_h264_enc_get_gop(param, &gop);
            esp_h264_enc_get_fps(param, &fps);
            has_params = true;
        }
        xSemaphoreGive(g_h264_runtime_mutex);
    }

    cJSON *root = cJSON_CreateObject();
    if (has_params) {
        cJSON_AddNumberToObject(root, "bitrate", bitrate);
        cJSON_AddNumberToObject(root, "gop", gop);
        cJSON_AddNumberToObject(root, "fps", fps);
        cJSON_AddNumberToObject(root, "width", (double)width);
        cJSON_AddNumberToObject(root, "height", (double)height);
    }
    cJSON_AddStringToObject(root, "status", encoder_ready ? "ok" : "no_encoder");

    char *js = cJSON_PrintUnformatted(root);
    if (js) { httpd_resp_sendstr(req, js); free(js); }
    cJSON_Delete(root);
    return ESP_OK;
}

/* ================================================================
 *  HTTP Server Setup
 * ================================================================ */

static esp_err_t board_config_get_handler(httpd_req_t *req)
{
    httpd_resp_set_type(req, "application/json; charset=utf-8");
    httpd_resp_set_hdr(req, "Cache-Control", "no-store");
#if CONFIG_RAINBOT_BOARD_SINGLE
    httpd_resp_sendstr(req, "{\"mode\":\"single\",\"local\":\"A\",\"peer\":\"\",\"peerId\":\"\"}");
#elif CONFIG_RAINBOT_BOARD_DUAL_A
    httpd_resp_sendstr(req, "{\"mode\":\"dual\",\"local\":\"A\",\"peer\":\"192.168.4.11\",\"peerId\":\"B\"}");
#elif CONFIG_RAINBOT_BOARD_DUAL_B
    httpd_resp_sendstr(req, "{\"mode\":\"dual\",\"local\":\"B\",\"peer\":\"192.168.4.10\",\"peerId\":\"A\"}");
#else
#error "Select a RainBotRTC board mode in menuconfig"
#endif
    return ESP_OK;
}

// Serve the embedded WebRTC test HTML page
static esp_err_t html_get_handler(httpd_req_t *req)
{
    extern const unsigned char webrtc_test_html_start[] asm("_binary_webrtc_test_html_start");
    extern const unsigned char webrtc_test_html_end[] asm("_binary_webrtc_test_html_end");
    const size_t webrtc_test_html_size = (webrtc_test_html_end - webrtc_test_html_start);

    httpd_resp_set_type(req, "text/html; charset=utf-8");
    httpd_resp_set_hdr(req, "Cache-Control", "no-store");
    httpd_resp_send(req, (const char *)webrtc_test_html_start, webrtc_test_html_size);
    return ESP_OK;
}

/* Joystick POST handler: binary packet over UART1 */
static esp_err_t joystick_post_handler(httpd_req_t *req)
{
    httpd_resp_set_hdr(req, "Access-Control-Allow-Origin", "*");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Methods", "POST, OPTIONS");
    httpd_resp_set_hdr(req, "Access-Control-Allow-Headers", "Content-Type");
    if (req->method == HTTP_OPTIONS) { httpd_resp_send(req, NULL, 0); return ESP_OK; }

    char buf[128];
    if (req->content_len > sizeof(buf) - 1) {
        // Returning an error closes the socket so unread bytes cannot become the next request.
        httpd_resp_send_err(req, HTTPD_413_CONTENT_TOO_LARGE, NULL);
        return ESP_FAIL;
    }
    if (req->content_len == 0) {
        httpd_resp_set_status(req, "400 Bad Request");
        httpd_resp_set_type(req, "application/json");
        httpd_resp_sendstr(req, "{\"result\":\"bad_json\"}");
        return ESP_OK;
    }

    size_t total = 0;
    while (total < req->content_len) {
        size_t remaining = req->content_len - total;
        size_t room = sizeof(buf) - 1 - total;
        int r = httpd_req_recv(req, buf + total, MIN(remaining, room));
        if (r == HTTPD_SOCK_ERR_TIMEOUT) {
            httpd_resp_send_err(req, HTTPD_408_REQ_TIMEOUT, NULL);
            return ESP_FAIL;
        }
        if (r <= 0) {
            return ESP_FAIL;
        }
        total += (size_t)r;
    }
    buf[total] = '\0';

    cJSON *root = memchr(buf, '\0', total) ? NULL : cJSON_ParseWithOpts(buf, NULL, true);
    if (!root) {
        httpd_resp_set_status(req, "400 Bad Request");
        httpd_resp_set_type(req, "application/json");
        httpd_resp_sendstr(req, "{\"result\":\"bad_json\"}");
        return ESP_OK;
    }

    cJSON *jx = cJSON_GetObjectItem(root, "x");
    cJSON *jy = cJSON_GetObjectItem(root, "y");
    cJSON *ja = cJSON_GetObjectItem(root, "active");
    cJSON *jb = cJSON_GetObjectItem(root, "btn");
    bool valid = cJSON_GetArraySize(root) == 4 &&
                 jx && jy && ja && jb &&
                 cJSON_IsNumber(jx) && cJSON_IsNumber(jy) &&
                 cJSON_IsBool(ja) && cJSON_IsNumber(jb);
    if (valid) {
        valid = jx->valuedouble >= -100.0 && jx->valuedouble <= 100.0 &&
                jy->valuedouble >= -100.0 && jy->valuedouble <= 100.0 &&
                (jb->valuedouble == 0.0 || jb->valuedouble == 1.0);
    }
    if (!valid) {
        cJSON_Delete(root);
        httpd_resp_set_status(req, "400 Bad Request");
        httpd_resp_set_type(req, "application/json");
        httpd_resp_sendstr(req, "{\"result\":\"bad_fields\"}");
        return ESP_OK;
    }

    int x = (int)jx->valuedouble;
    int y = (int)jy->valuedouble;
    bool active = cJSON_IsTrue(ja);
    int btn = (int)jb->valuedouble;
    ESP_LOGD(TAG, "JOY x=%d y=%d active=%d btn=%d", x, y, (int)active, btn);

    // Binary packet: [0xAA 0xBB] [btn] [x] [y] [active] [0xCC 0xDD]
    uint8_t pkt[8];
    pkt[0] = 0xAA; pkt[1] = 0xBB;
    pkt[2] = (uint8_t)(btn & 1);
    pkt[3] = (int8_t)x;
    pkt[4] = (int8_t)y;
    pkt[5] = (uint8_t)active;
    pkt[6] = 0xCC; pkt[7] = 0xDD;
    uart_write_bytes(UART_NUM_1, pkt, 8);

    cJSON_Delete(root);
    httpd_resp_sendstr(req, "{\"result\":\"ok\"}");
    return ESP_OK;
}

static esp_err_t webrtc_http_init(void)
{
    httpd_config_t config = HTTPD_DEFAULT_CONFIG();
    config.max_uri_handlers = 16;
    config.stack_size = 7168;
    config.lru_purge_enable = true;

    esp_err_t ret = httpd_start(&g_httpd, &config);
    if (ret != ESP_OK) {
        ESP_LOGE(TAG, "HTTP server start failed on port 80: %d, trying port 8080", (int)ret);
        config.server_port = 8080;
        ret = httpd_start(&g_httpd, &config);
        if (ret != ESP_OK) {
            ESP_LOGE(TAG, "HTTP server start failed on port 8080: %d", (int)ret);
            return ret;
        }
        ESP_LOGI(TAG, "HTTP server started on port 8080 instead");
    }

    // WebRTC test page: GET /
    httpd_uri_t html_uri = {
        .uri = "/",
        .method = HTTP_GET,
        .handler = html_get_handler,
    };
    httpd_register_uri_handler(g_httpd, &html_uri);

    // WebRTC test page: GET /webrtc
    httpd_uri_t webrtc_html_uri = {
        .uri = "/webrtc",
        .method = HTTP_GET,
        .handler = html_get_handler,
    };
    httpd_register_uri_handler(g_httpd, &webrtc_html_uri);

    // SSE endpoint: GET /webrtc/signal
    httpd_uri_t sse_uri = {
        .uri = "/webrtc/signal",
        .method = HTTP_GET,
        .handler = sse_get_handler,
    };
    httpd_register_uri_handler(g_httpd, &sse_uri);

    // POST endpoint: POST /webrtc/signal
    httpd_uri_t post_uri = {
        .uri = "/webrtc/signal",
        .method = HTTP_POST,
        .handler = signal_post_handler,
    };
    httpd_register_uri_handler(g_httpd, &post_uri);

    // OPTIONS for CORS preflight
    httpd_uri_t options_uri = {
        .uri = "/webrtc/signal",
        .method = HTTP_OPTIONS,
        .handler = signal_post_handler,  // same handler handles OPTIONS
    };
    httpd_register_uri_handler(g_httpd, &options_uri);

    // Camera control: POST /camera/control
    httpd_uri_t cam_ctrl_uri = {
        .uri = "/camera/control",
        .method = HTTP_POST,
        .handler = camera_control_post_handler,
    };
    httpd_register_uri_handler(g_httpd, &cam_ctrl_uri);

    // Camera control: OPTIONS /camera/control (CORS preflight)
    httpd_uri_t cam_ctrl_options_uri = {
        .uri = "/camera/control",
        .method = HTTP_OPTIONS,
        .handler = camera_control_post_handler,
    };
    httpd_register_uri_handler(g_httpd, &cam_ctrl_options_uri);

    // Camera status: GET /camera/status
    httpd_uri_t cam_status_uri = {
        .uri = "/camera/status",
        .method = HTTP_GET,
        .handler = camera_status_get_handler,
    };
    httpd_register_uri_handler(g_httpd, &cam_status_uri);

    // Encoder control: POST /encoder/control
    httpd_uri_t enc_ctrl_uri = {
        .uri = "/encoder/control",
        .method = HTTP_POST,
        .handler = encoder_control_post_handler,
    };
    httpd_register_uri_handler(g_httpd, &enc_ctrl_uri);

    // Encoder control: OPTIONS /encoder/control (CORS prefight)
    httpd_uri_t enc_ctrl_options_uri = {
        .uri = "/encoder/control",
        .method = HTTP_OPTIONS,
        .handler = encoder_control_post_handler,
    };
    httpd_register_uri_handler(g_httpd, &enc_ctrl_options_uri);

    // Encoder status: GET /encoder/status
    httpd_uri_t enc_status_uri = {
        .uri = "/encoder/status",
        .method = HTTP_GET,
        .handler = encoder_status_get_handler,
    };
    httpd_register_uri_handler(g_httpd, &enc_status_uri);

    httpd_uri_t board_config_uri = {
        .uri = "/board/config",
        .method = HTTP_GET,
        .handler = board_config_get_handler,
    };
    httpd_register_uri_handler(g_httpd, &board_config_uri);

    // Joystick endpoint
    httpd_uri_t joystick_uri = {
        .uri = "/joystick", .method = HTTP_POST, .handler = joystick_post_handler,
    };
    httpd_register_uri_handler(g_httpd, &joystick_uri);
    httpd_uri_t joystick_opt_uri = {
        .uri = "/joystick", .method = HTTP_OPTIONS, .handler = joystick_post_handler,
    };
    httpd_register_uri_handler(g_httpd, &joystick_opt_uri);

    ESP_LOGI(TAG, "WebRTC HTTP signaling + camera controls ready");
    return ESP_OK;
}

/* ================================================================
 *  Public Init Function  (camera_fd for V4L2 exposure/gain control)
 * ================================================================ */

esp_err_t webrtc_video_init(int camera_fd, uint32_t width, uint32_t height)
{
    ESP_LOGI(TAG, "=== WebRTC Video Init ===");
    if (width == 0 || height == 0 || width > UINT16_MAX || height > UINT16_MAX) {
        ESP_LOGE(TAG, "Invalid camera frame size %" PRIu32 "x%" PRIu32, width, height);
        return ESP_FAIL;
    }
    g_video_width = width;
    g_video_height = height;
    ESP_LOGI(TAG, "Video format: %" PRIu32 "x%" PRIu32 " YUV420", g_video_width, g_video_height);

    // Store camera fd for exposure/gain V4L2 controls
    g_camera_fd = camera_fd;

    // Suppress noisy internal library debug logs that kill video performance
    esp_log_level_set("PEER_DEF", ESP_LOG_WARN);
    esp_log_level_set("AGENT", ESP_LOG_NONE);
    esp_log_level_set("UDP", ESP_LOG_NONE);

    // UART1 for joystick serial output (TX only, GPIO 21, 115200 8N1)
    uart_config_t uart_cfg = {
        .baud_rate  = 115200,
        .data_bits  = UART_DATA_8_BITS,
        .parity     = UART_PARITY_DISABLE,
        .stop_bits  = UART_STOP_BITS_1,
        .flow_ctrl  = UART_HW_FLOWCTRL_DISABLE,
    };
    ESP_ERROR_CHECK(uart_driver_install(UART_NUM_1, 256, 0, 0, NULL, 0));
    ESP_ERROR_CHECK(uart_param_config(UART_NUM_1, &uart_cfg));
    ESP_ERROR_CHECK(uart_set_pin(UART_NUM_1, 21, UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE));
    ESP_LOGI(TAG, "UART1 joystick TX on GPIO 21 (115200 8N1)");

    // Create SSE message queue
    g_sse_queue = xQueueCreate(WEBRTC_SSE_QUEUE_LEN, sizeof(char *));
    if (!g_sse_queue) {
        ESP_LOGE(TAG, "SSE queue create failed");
        return ESP_FAIL;
    }

    g_sse_mutex = xSemaphoreCreateMutex();
    if (!g_sse_mutex) {
        ESP_LOGE(TAG, "SSE mutex create failed");
        return ESP_FAIL;
    }

    g_peer_mutex = xSemaphoreCreateMutex();
    if (!g_peer_mutex) {
        ESP_LOGE(TAG, "Peer mutex create failed");
        return ESP_FAIL;
    }
    // Serialize peer close/open/replace; g_peer_mutex only guards handle refs.
    g_peer_lifecycle_mutex = xSemaphoreCreateMutex();
    if (!g_peer_lifecycle_mutex) {
        ESP_LOGE(TAG, "Peer lifecycle mutex create failed");
        vSemaphoreDelete(g_peer_mutex);
        g_peer_mutex = NULL;
        return ESP_FAIL;
    }

    // Initialize WebRTC peer FIRST (needs fresh PSRAM before encoder's internal alloc)
    if (webrtc_peer_init() != ESP_OK) {
        ESP_LOGE(TAG, "Peer init failed");
        return ESP_FAIL;
    }

    // Initialize H.264 encoder (internal buffers for 1080p may fragment PSRAM)
    if (h264_encoder_init() != ESP_OK) {
        ESP_LOGE(TAG, "H.264 init failed");
        return ESP_FAIL;
    }

    // Single in-flight frame handshake between camera callback and encoder
    g_frame_ready_sem = xSemaphoreCreateBinary();
    g_frame_done_sem = xSemaphoreCreateBinary();
    if (!g_frame_ready_sem || !g_frame_done_sem) {
        ESP_LOGE(TAG, "Frame semaphore create failed");
        if (g_frame_ready_sem) {
            vSemaphoreDelete(g_frame_ready_sem);
            g_frame_ready_sem = NULL;
        }
        if (g_frame_done_sem) {
            vSemaphoreDelete(g_frame_done_sem);
            g_frame_done_sem = NULL;
        }
        return ESP_FAIL;
    }
    // Encoder on CPU1 (isolated from WiFi/peer), priority 15 (highest, no preemption)
    if (xTaskCreatePinnedToCore(encoder_task, "webrtc_enc", 12288, NULL, 15, &g_encoder_task, 1) != pdPASS) {
        ESP_LOGE(TAG, "Encoder task create failed");
        return ESP_FAIL;
    }

    // Start HTTP signaling server
    if (webrtc_http_init() != ESP_OK) {
        ESP_LOGE(TAG, "HTTP init failed");
        return ESP_FAIL;
    }

    ESP_LOGI(TAG, "=== WebRTC HTTP signaling ready (check main for IP) ===");

    return ESP_OK;
}

/* ================================================================
 *  Start Peer Connection (call after SSE client connects)
 * ================================================================ */

void webrtc_start_connection(void)
{
    esp_peer_handle_t peer = peer_acquire();
    if (peer) {
        ESP_LOGI(TAG, "Starting new WebRTC connection...");
        esp_peer_new_connection(peer);
        peer_release();
    }
}
