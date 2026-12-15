/*
 * ESP32-C5 standalone SoftAP for the dual-board RainBotRTC setup.
 *
 * P4 camera A uses static 192.168.4.10 and P4 camera B uses static
 * 192.168.4.11. The DHCP pool is deliberately restricted to .4-.9 so it
 * cannot lease either camera address to a phone or browser client.
 */

#include <assert.h>
#include <stdio.h>
#include <string.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "esp_err.h"
#include "esp_log.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_netif.h"
#include "nvs_flash.h"
#include "lwip/ip4_addr.h"
#include "dhcpserver/dhcpserver.h"

static const char *TAG = "c5_ap";

void app_main(void)
{
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ESP_ERROR_CHECK(nvs_flash_init());
    }

    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());

    esp_netif_t *ap_netif = esp_netif_create_default_wifi_ap();
    assert(ap_netif);

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    esp_netif_ip_info_t ip_info = {};
    IP4_ADDR(&ip_info.ip, 192, 168, 4, 1);
    IP4_ADDR(&ip_info.gw, 192, 168, 4, 1);
    IP4_ADDR(&ip_info.netmask, 255, 255, 255, 0);

    dhcps_lease_t lease_pool = {
        .enable = true,
    };
    IP4_ADDR(&lease_pool.start_ip, 192, 168, 4, 4);
    IP4_ADDR(&lease_pool.end_ip, 192, 168, 4, 9);

    ESP_ERROR_CHECK(esp_netif_dhcps_stop(ap_netif));
    ESP_ERROR_CHECK(esp_netif_set_ip_info(ap_netif, &ip_info));
    ESP_ERROR_CHECK(esp_netif_dhcps_option(
        ap_netif, ESP_NETIF_OP_SET, ESP_NETIF_REQUESTED_IP_ADDRESS,
        &lease_pool, sizeof(lease_pool)));
    ESP_ERROR_CHECK(esp_netif_dhcps_start(ap_netif));

    ESP_ERROR_CHECK(esp_wifi_set_country_code("CN", true));
    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_AP));

    wifi_config_t ap_config = {
        .ap = {
            .ssid = "ROBOT_CAM_DUAL",
            .password = "",
            .channel = 149,
            .authmode = WIFI_AUTH_OPEN,
            .max_connection = 4,
            .ssid_hidden = 0,
            .beacon_interval = 100,
        },
    };
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_AP, &ap_config));
    ESP_ERROR_CHECK(esp_wifi_start());

    wifi_config_t config_read;
    ESP_ERROR_CHECK(esp_wifi_get_config(WIFI_IF_AP, &config_read));
    ESP_LOGI(TAG, "SoftAP started:");
    ESP_LOGI(TAG, "  SSID:     %s", config_read.ap.ssid);
    ESP_LOGI(TAG, "  Channel:  %d", config_read.ap.channel);
    ESP_LOGI(TAG, "  AP IP:    192.168.4.1");
    ESP_LOGI(TAG, "  P4 A:     192.168.4.10 (static)");
    ESP_LOGI(TAG, "  P4 B:     192.168.4.11 (static)");
    ESP_LOGI(TAG, "  DHCP:     192.168.4.4-192.168.4.9");

    wifi_sta_list_t sta_list;
    while (1) {
        vTaskDelay(pdMS_TO_TICKS(10000));
        if (esp_wifi_ap_get_sta_list(&sta_list) == ESP_OK) {
            ESP_LOGI(TAG, "Connected clients: %d", sta_list.num);
        }
    }
}
