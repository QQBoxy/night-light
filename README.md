# night-light

ESP8266 夜燈韌體。沿用 `lightboxy` 的開關與亮度控制，透過與 `duckfan` 相同的 WSS broker 協定接收指令及回報狀態。

## 建置與本機設定

1. 在專案根目錄執行 `cp night_light_config.example.h night_light_config.h`。
2. 在本機設定檔填入 Wi-Fi 資料、`BROKER_TOKEN`、`BROKER_HOST`、`BROKER_PATH` 和夜燈專用的 `BROKER_CLIENT_ID`。主機欄只填主機名稱，路徑以 `/` 開頭，WSS 使用 443 埠。
3. 依 broker 權限填入四個 topic。各 topic 須相異，長度上限為 128 位元組。
4. 執行 `pio run -e esp01s` 編譯。板型設定為 `esp01_1m`（ESP8266、1 MB Flash），序列埠速率為 `115200`。沒有本機設定時仍可編譯，啟動後會維持關燈並提示設定。

連上 Wi-Fi 並完成 SNTP 校時後，以 BearSSL 和內建的 DuckFan 根憑證清單驗證 broker，再送出帶有 Bearer Token 與 `X-Client-ID` 的 WebSocket 握手。斷線後重新連線與訂閱，燈光維持原輸出。

## 公開儲存庫與建置產物

- Wi-Fi 名稱與密碼、broker Token、實際主機與路徑、裝置 Client ID 和部署用 topic 只填在本機的 `night_light_config.h`。公開範本保留空字串，文件使用欄位名稱或佔位符。
- 提交前可用 `git check-ignore night_light_config.h .pio/build/esp01s/firmware.bin` 確認本機設定與建置目錄套用忽略規則，再用 `git diff --cached` 檢查將提交的內容。忽略規則只會排除尚未追蹤的檔案。[GitHub 防止機密資料誤提交的說明](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/removing-sensitive-data-from-a-repository#avoiding-accidental-commits-in-the-future)
- 使用本機設定編譯的韌體會內嵌設定值，請將 `firmware.bin`、`firmware.elf` 等產物留在本機，避免上傳到公開 Releases 或 CI 產物。建置已關閉 WebSocket 除錯，分享日誌前也請先移除憑證與部署資訊。

## 開關與亮度

| 功能 | 指令 topic | 狀態 topic | `payload.value` |
| --- | --- | --- | --- |
| 開關 | `BROKER_SWITCH_IN_TOPIC` | `BROKER_SWITCH_OUT_TOPIC` | JSON 整數 `0` 關燈、`1` 開燈 |
| 亮度 | `BROKER_BRIGHTNESS_IN_TOPIC` | `BROKER_BRIGHTNESS_OUT_TOPIC` | JSON 整數 `0`～`255` |

韌體啟動時關燈，亮度設定值為 255。關燈時可以先設定亮度，下次開燈會套用該值。亮度為 0 時 PWM 輸出為 0，開關設定值仍可為 1。主燈由 GPIO0 輸出 PWM，ESP-01S 的 GPIO2 板載 LED 以反相 PWM 同步顯示。上板前請核對模組版本和接腳。[Ai-Thinker ESP8266 模組規格](https://docs.ai-thinker.com/en/esp8266/)

## WSS 訊息流程

1. Broker 送出 `{"type":"ready"}` 後，夜燈分別對兩個指令 topic 送出 `subscribe`。收到各自的 `subscribed` 後，夜燈立即發布對應狀態。重連時也會回報當下的開關和亮度。
2. 控制端可發布 `{"topic":"<SWITCH_COMMAND_TOPIC>","payload":{"value":1}}` 開燈，或發布 `{"topic":"<BRIGHTNESS_COMMAND_TOPIC>","payload":{"value":128}}` 調整亮度。發送前請以本機設定的 topic 取代佔位符。
3. 夜燈接收 broker 轉送的 `message`，驗證 topic、`deliveryId` 和數值後套用指令，送出同一指令 topic 及原 `deliveryId` 的 `ack`，再向對應的狀態 topic 發布 `{"value":128}` 形式的 payload。
4. 控制端也可向開關或亮度的指令 topic 發送 `{"type":"getPower"}` 或 `{"type":"getBrightness"}` 作為 payload。查詢及訂閱時的回報會帶上 `type: "powerState"` 或 `type: "brightnessState"`，以及目前的 `value`。查詢回報送出後才會確認傳遞。
