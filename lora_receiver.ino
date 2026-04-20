/*
 * ============================================================
 *  SIBOL SMART GARDEN — LORA RECEIVER
 * ============================================================
 *  Radio    : LoRa SX1276/SX1278
 *  Network  : WiFiManager captive portal
 *  Cloud    : Laravel API  (HTTPS POST)
 *  MQTT     : HiveMQ Cloud (TLS)
 *
 *  Receives from transmitter:
 *    - Sensor packets  (JSON)
 *    - Image chunks    (pipe-delimited, reassembled here)
 *
 *  Sends to transmitter:
 *    - Pump commands   ("CMD|{state:on/off/auto}")
 *
 *  Pin Map
 *  -------
 *  LoRa  : SS=5  RST=14  DIO0=2
 *  LCD   : SDA=21  SCL=22
 * ============================================================
 */

#include <SPI.h>
#include <LoRa.h>
#include <Wire.h>
#include <LiquidCrystal_I2C.h>
#include <WiFi.h>
#include <WiFiManager.h>
#include <HTTPClient.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>

// ─── LoRa Pins ───────────────────────────────────────────────────────────────
#define LORA_SS    5
#define LORA_RST   14
#define LORA_DIO0  2
#define LORA_BAND  915E6   // Match transmitter region

// ─── LCD ─────────────────────────────────────────────────────────────────────
#define SDA_PIN 21
#define SCL_PIN 22
LiquidCrystal_I2C lcd(0x27, 16, 2);

// ─── Laravel API ─────────────────────────────────────────────────────────────
#define API_URL "https://sibol-web.onrender.com/api/send"

// ─── MQTT ────────────────────────────────────────────────────────────────────
#define MQTT_BROKER "a9e63c71453b4f608f3d556262a3d055.s1.eu.hivemq.cloud"
#define MQTT_PORT    8883
#define MQTT_USER    "sibol"
#define MQTT_PASS    "052904Jherald!"

WiFiClientSecure tlsClient;
PubSubClient     mqttClient(tlsClient);
String           mqttTopic         = "";
unsigned long    lastMqttReconnect = 0;

// ─── Image Reassembly ────────────────────────────────────────────────────────
/*
 *  Chunked image protocol (receiver side):
 *
 *    1.  JSON  {"type":"img_start","id":"ESP-xxx","total":N,"chunks":C}
 *           → allocate buffer, record expected size
 *
 *    2.  C×  "IMG|<id>|<idx>|<total>|<base64data>"
 *           → append data to buffer in order
 *           → detect & fill gaps if a chunk is missing (marks as corrupt)
 *
 *    3.  JSON  {"type":"img_end","id":"ESP-xxx","len":N}
 *           → validate header + completeness → send to API
 */
#define IMAGE_TIMEOUT_MS   60000UL   // Max time to wait for all chunks
#define CHUNK_SIZE         180       // Must match transmitter CHUNK_SIZE

String   imageBuffer     = "";
uint32_t expectedChunks  = 0;
uint32_t receivedChunks  = 0;
uint32_t expectedLen     = 0;
bool     receivingImage  = false;
bool     imageReady      = false;
unsigned long imageStartTime = 0;

// Track which chunk index we expect next (for gap detection)
uint32_t nextExpectedChunk = 0;

// ─── Remote Sensor State ─────────────────────────────────────────────────────
String   remoteESP_ID = "";
float    r_soilTemp   = 0, r_moisture = 0, r_ph = 0;
uint16_t r_ec = 0, r_n = 0, r_p = 0, r_k = 0;
float    r_airTemp    = 0, r_airHum = 0;
String   r_pump       = "OFF";
String   r_pumpMode   = "AUTO";

// ─── Uptime Counters ─────────────────────────────────────────────────────────
unsigned long totalSensorPackets = 0;
unsigned long totalImagesRx      = 0;
unsigned long totalImagesFailed  = 0;

// =============================================================================
//  UTILITY
// =============================================================================

void lcdPrint(String line1, String line2) {
  lcd.clear();
  lcd.setCursor(0, 0); lcd.print(line1.substring(0, 16));
  lcd.setCursor(0, 1); lcd.print(line2.substring(0, 16));
}

// =============================================================================
//  MQTT
// =============================================================================

/*
 *  MQTT callback:
 *    - Receives pump command from app/dashboard
 *    - Forwards it to the transmitter via LoRa as "CMD|<json>"
 *    - The JSON payload is the raw MQTT message (e.g., {"state":"on"})
 */
void mqttCallback(char* topic, byte* payload, unsigned int length) {
  String msg = "";
  for (unsigned int i = 0; i < length; i++) msg += (char)payload[i];

  Serial.println("[MQTT] [" + String(topic) + "] → " + msg);

  // Validate it looks like a pump command before forwarding
  StaticJsonDocument<128> doc;
  DeserializationError err = deserializeJson(doc, msg);
  if (err) {
    Serial.println("[MQTT] JSON parse error: " + String(err.c_str()));
    return;
  }

  String state = doc["state"] | "";
  if (state != "on" && state != "off" && state != "auto") {
    Serial.println("[MQTT] Unknown state: " + state);
    return;
  }

  // Forward to transmitter over LoRa
  String loraCmd = "CMD|" + msg;
  LoRa.beginPacket();
  LoRa.print(loraCmd);
  LoRa.endPacket();

  Serial.println("[LORA TX] CMD forwarded: " + loraCmd);
  lcdPrint("CMD → TX", "Pump: " + state);
}

void connectMQTT() {
  if (remoteESP_ID.length() == 0) return;

  tlsClient.setInsecure(); // TODO: pin CA cert for production
  mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
  mqttClient.setCallback(mqttCallback);
  mqttClient.setBufferSize(512);

  String clientId = "sibol-rx-" + remoteESP_ID;
  mqttTopic = "esp/" + remoteESP_ID + "/irrigation";

  Serial.println("[MQTT] Connecting as " + clientId);
  lcdPrint("MQTT Connect...", clientId.substring(0, 16));

  if (mqttClient.connect(clientId.c_str(), MQTT_USER, MQTT_PASS)) {
    mqttClient.subscribe(mqttTopic.c_str());
    Serial.println("[MQTT] Connected! Topic: " + mqttTopic);
    lcdPrint("MQTT OK", mqttTopic.substring(4, 20));
  } else {
    Serial.printf("[MQTT] Failed, rc=%d\n", mqttClient.state());
    lcdPrint("MQTT Failed", "rc=" + String(mqttClient.state()));
  }
}

// =============================================================================
//  API — SEND SENSOR DATA
// =============================================================================

void sendSensorToAPI() {
  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("[API] WiFi not connected — skipping");
    return;
  }

  StaticJsonDocument<300> doc;
  doc["esp_api_key"]             = remoteESP_ID;
  doc["soil_temperature"]        = r_soilTemp;
  doc["soil_moisture"]           = r_moisture;
  doc["ph"]                      = r_ph;
  doc["electrical_conductivity"] = r_ec;
  doc["nitrogen"]                = r_n;
  doc["phosphorus"]              = r_p;
  doc["potassium"]               = r_k;
  doc["air_temperature"]         = r_airTemp;
  doc["air_humidity"]            = r_airHum;
  doc["pump"]                    = r_pump;
  doc["pump_mode"]               = r_pumpMode;

  String payload;
  serializeJson(doc, payload);

  Serial.println("[API] Sending sensor data...");

  HTTPClient http;
  http.begin(API_URL);
  http.addHeader("Content-Type", "application/json");
  http.addHeader("Accept",       "application/json");
  http.setTimeout(10000);

  int code = http.POST(payload);

  if (code > 0) {
    String resp = http.getString();
    Serial.printf("[API] HTTP %d | %s\n", code, resp.substring(0, 80).c_str());

    if (code == 200 || code == 201) {
      lcdPrint("API OK", "Sensor #" + String(totalSensorPackets));

      // Parse crop name from response if present
      StaticJsonDocument<256> respDoc;
      if (!deserializeJson(respDoc, resp)) {
        if (respDoc.containsKey("crop")) {
          String crop = respDoc["crop"].as<String>();
          Serial.println("[API] Crop: " + crop);
        }
      }
    } else {
      lcdPrint("API Error", "HTTP:" + String(code));
    }
  } else {
    Serial.println("[API] Request failed: " + http.errorToString(code));
    lcdPrint("API Failed", http.errorToString(code));
  }

  http.end();
}

// =============================================================================
//  API — SEND IMAGE DATA
// =============================================================================

void sendImageToAPI() {
  if (WiFi.status() != WL_CONNECTED || imageBuffer.length() == 0) {
    Serial.println("[API] Cannot send image — WiFi lost or buffer empty");
    return;
  }

  size_t imgLen = imageBuffer.length();
  Serial.printf("[API] Uploading image: %d chars\n", imgLen);
  lcdPrint("Uploading Image", String(imgLen / 1024) + "KB");

  // Heap check before large allocation
  if (ESP.getFreeHeap() < imgLen + 4096) {
    Serial.printf("[API] Insufficient heap (%d free) for %d byte image\n",
                  ESP.getFreeHeap(), imgLen);
    lcdPrint("Image Skipped", "Low memory");
    return;
  }

  DynamicJsonDocument doc(imgLen + 600);
  doc["esp_api_key"]             = remoteESP_ID;
  doc["soil_temperature"]        = r_soilTemp;
  doc["soil_moisture"]           = r_moisture;
  doc["ph"]                      = r_ph;
  doc["electrical_conductivity"] = r_ec;
  doc["nitrogen"]                = r_n;
  doc["phosphorus"]              = r_p;
  doc["potassium"]               = r_k;
  doc["air_temperature"]         = r_airTemp;
  doc["air_humidity"]            = r_airHum;
  doc["pump"]                    = r_pump;
  doc["pump_mode"]               = r_pumpMode;
  doc["image"]                   = imageBuffer;

  String payload;
  serializeJson(doc, payload);

  HTTPClient http;
  http.begin(API_URL);
  http.addHeader("Content-Type", "application/json");
  http.addHeader("Accept",       "application/json");
  http.setTimeout(30000); // Images need more time

  int code = http.POST(payload);

  if (code > 0) {
    String resp = http.getString();
    Serial.printf("[API] Image HTTP %d\n", code);
    if (code == 200 || code == 201) {
      totalImagesRx++;
      lcdPrint("Image OK!", "#" + String(totalImagesRx));
      Serial.println("[API] Image uploaded successfully");

      StaticJsonDocument<256> respDoc;
      if (!deserializeJson(respDoc, resp)) {
        if (respDoc.containsKey("crop")) {
          Serial.println("[API] Crop: " + respDoc["crop"].as<String>());
        }
      }
    } else {
      totalImagesFailed++;
      lcdPrint("Image Failed", "HTTP:" + String(code));
      Serial.println("[API] Image upload error: " + String(code));
    }
  } else {
    totalImagesFailed++;
    Serial.println("[API] Image request failed: " + http.errorToString(code));
    lcdPrint("Image Failed", http.errorToString(code));
  }

  http.end();
}

// =============================================================================
//  IMAGE REASSEMBLY
// =============================================================================

void resetImageState() {
  imageBuffer        = "";
  expectedChunks     = 0;
  receivedChunks     = 0;
  nextExpectedChunk  = 0;
  expectedLen        = 0;
  receivingImage     = false;
  imageReady         = false;
  Serial.println("[IMG] State reset");
}

/*
 *  Handle a single incoming image chunk packet.
 *  Format: "IMG|<espID>|<chunkIdx>|<totalChunks>|<base64data>"
 */
void handleImageChunk(const String& packet) {
  // Parse pipe-delimited fields
  // IMG | espID | chunkIdx | totalChunks | data
  //  0     1        2           3           4
  int p0 = 3;                          // after "IMG"
  int p1 = packet.indexOf('|', p0 + 1); // after espID
  int p2 = packet.indexOf('|', p1 + 1); // after chunkIdx
  int p3 = packet.indexOf('|', p2 + 1); // after totalChunks

  if (p1 < 0 || p2 < 0 || p3 < 0) {
    Serial.println("[IMG] Malformed chunk — skipping");
    return;
  }

  String   espID      = packet.substring(p0 + 1, p1);
  uint32_t chunkIdx   = packet.substring(p1 + 1, p2).toInt();
  uint32_t totalChks  = packet.substring(p2 + 1, p3).toInt();
  String   data       = packet.substring(p3 + 1);

  // Update remote ID if needed
  if (remoteESP_ID.length() == 0 && espID.length() > 0) {
    remoteESP_ID = espID;
  }

  // Gap detection: if we missed chunks, pad with placeholder spaces
  // (image will be invalid but we report it cleanly instead of crashing)
  if (chunkIdx > nextExpectedChunk) {
    uint32_t missing = chunkIdx - nextExpectedChunk;
    Serial.printf("[IMG] Gap detected: expected chunk %d, got %d (%d missing)\n",
                  nextExpectedChunk, chunkIdx, missing);
    // Pad gap with null chars — image will fail validation on img_end
    for (uint32_t m = 0; m < missing * CHUNK_SIZE; m++) {
      imageBuffer += '\0';
    }
  }

  imageBuffer   += data;
  receivedChunks = chunkIdx + 1;
  nextExpectedChunk = chunkIdx + 1;

  // Reset timeout on each received chunk
  imageStartTime = millis();

  // Progress every 10 chunks
  if (chunkIdx % 10 == 0) {
    int pct = (totalChks > 0) ? (receivedChunks * 100) / totalChks : 0;
    Serial.printf("[IMG] RX %d%% (chunk %d/%d)\n", pct, receivedChunks, totalChks);
    lcdPrint("Image RX", String(pct) + "% " + String(receivedChunks) + "/" + String(totalChks));
  }
}

// =============================================================================
//  LORA PACKET HANDLER
// =============================================================================

void handleLoRaPacket(const String& packet, int rssi) {

  // ── Chunked image data ────────────────────────────────────────────────────
  if (packet.startsWith("IMG|")) {
    if (!receivingImage) {
      Serial.println("[IMG] Chunk arrived before img_start — ignoring");
      return;
    }
    handleImageChunk(packet);
    return;
  }

  // ── JSON packets ──────────────────────────────────────────────────────────
  StaticJsonDocument<512> doc;
  DeserializationError err = deserializeJson(doc, packet);
  if (err) {
    Serial.println("[LORA] JSON parse error: " + String(err.c_str()));
    return;
  }

  String type = doc["type"] | "";
  String id   = doc["id"]   | "";

  // ── Update remote ID + MQTT topic if changed ──────────────────────────────
  if (id.length() > 0 && id != remoteESP_ID) {
    Serial.println("[LORA] New remote ID: " + id);
    remoteESP_ID = id;
    // Re-subscribe MQTT with correct ID-based topic
    if (mqttClient.connected()) mqttClient.disconnect();
    connectMQTT();
  }

  // ── SENSOR packet ─────────────────────────────────────────────────────────
  if (type == "sensor") {
    r_soilTemp = doc["st"] | 0.0f;
    r_moisture = doc["sm"] | 0.0f;
    r_ph       = doc["ph"] | 0.0f;
    r_ec       = doc["ec"] | 0;
    r_n        = doc["n"]  | 0;
    r_p        = doc["p"]  | 0;
    r_k        = doc["k"]  | 0;
    r_airTemp  = doc["at"] | 0.0f;
    r_airHum   = doc["ah"] | 0.0f;
    r_pump     = doc["pump"] | String("OFF");
    r_pumpMode = doc["pmod"] | String("AUTO");

    totalSensorPackets++;

    Serial.printf("[SENSOR] M:%.1f%% T:%.1fC pH:%.2f EC:%d RSSI:%d\n",
                  r_moisture, r_soilTemp, r_ph, r_ec, rssi);
    Serial.printf("         N:%d P:%d K:%d AT:%.1f AH:%.1f Pump:%s/%s\n",
                  r_n, r_p, r_k, r_airTemp, r_airHum,
                  r_pump.c_str(), r_pumpMode.c_str());

    lcdPrint("M:" + String(r_moisture, 1) + "% pH:" + String(r_ph, 1),
             "T:" + String(r_soilTemp, 1) + " " + r_pump);

    sendSensorToAPI();

  // ── IMAGE START ───────────────────────────────────────────────────────────
  } else if (type == "img_start") {
    expectedLen    = doc["total"]  | 0;
    expectedChunks = doc["chunks"] | 0;

    // Free old buffer first
    imageBuffer = "";
    imageBuffer.reserve(expectedLen + 64);

    receivedChunks    = 0;
    nextExpectedChunk = 0;
    receivingImage    = true;
    imageReady        = false;
    imageStartTime    = millis();

    Serial.printf("[IMG] Start: %d chars expected, %d chunks\n",
                  expectedLen, expectedChunks);
    lcdPrint("Image Incoming", String(expectedChunks) + " chunks");

  // ── IMAGE END ─────────────────────────────────────────────────────────────
  } else if (type == "img_end") {
    receivingImage = false;
    uint32_t rxLen = imageBuffer.length();
    bool     complete = (rxLen >= expectedLen * 0.98);
    bool     validHdr = imageBuffer.startsWith("/9j/");

    Serial.printf("[IMG] End: got %d/%d chars | complete:%d | validHdr:%d\n",
                  rxLen, expectedLen, complete, validHdr);
    Serial.printf("[IMG] Chunks rx: %d/%d\n", receivedChunks, expectedChunks);

    if (rxLen > 0 && validHdr && complete) {
      imageReady = true;
      Serial.println("[IMG] Image valid — sending to API");
      sendImageToAPI();
    } else {
      totalImagesFailed++;
      String reason = !validHdr  ? "Bad JPEG header"
                    : !complete  ? "Incomplete (" + String(rxLen) + "/" + String(expectedLen) + ")"
                                 : "Unknown";
      Serial.println("[IMG] Invalid — " + reason);
      lcdPrint("Image Bad", reason.substring(0, 16));
    }

    resetImageState();

  } else if (type.length() > 0) {
    Serial.println("[LORA] Unknown type: " + type);
  }
}

// =============================================================================
//  SETUP
// =============================================================================

void setup() {
  Serial.begin(115200);
  delay(500);

  // LCD
  Wire.begin(SDA_PIN, SCL_PIN);
  lcd.init();
  lcd.backlight();
  lcdPrint("Sibol RX", "Booting...");
  Serial.println("\n===== SIBOL RX BOOT =====");

  // WiFiManager
  lcdPrint("Connecting WiFi", "Check AP if new");
  WiFiManager wm;
  wm.setConfigPortalTimeout(180);

  if (!wm.autoConnect("SibolGarden-RX", "sibol1234")) {
    Serial.println("[WIFI] Failed — restarting");
    lcdPrint("WiFi Failed", "Restarting...");
    delay(3000);
    ESP.restart();
  }

  Serial.println("[WIFI] Connected: " + WiFi.SSID());
  Serial.println("[WIFI] IP: " + WiFi.localIP().toString());
  lcdPrint("WiFi OK", WiFi.localIP().toString());
  delay(1500);

  // LoRa
  LoRa.setPins(LORA_SS, LORA_RST, LORA_DIO0);
  if (!LoRa.begin(LORA_BAND)) {
    Serial.println("[LORA] Init FAILED!");
    lcdPrint("LoRa FAILED", "Check wiring");
    while (true) { delay(1000); }
  }
  LoRa.setSpreadingFactor(10);    // Must match transmitter
  LoRa.setSignalBandwidth(125E3);
  LoRa.setCodingRate4(5);
  LoRa.enableCrc();
  Serial.println("[LORA] Ready");

  Serial.println("=========================");
  Serial.println("[RX] Waiting for LoRa packets...\n");
  lcdPrint("Sibol RX Ready", "Waiting LoRa...");
}

// =============================================================================
//  LOOP
// =============================================================================

void loop() {
  unsigned long now = millis();

  // ── 1. MQTT keep-alive ────────────────────────────────────────────────────
  if (remoteESP_ID.length() > 0) {
    if (!mqttClient.connected()) {
      if (now - lastMqttReconnect >= 5000) {
        lastMqttReconnect = now;
        Serial.println("[MQTT] Reconnecting...");
        connectMQTT();
      }
    } else {
      mqttClient.loop();
    }
  }

  // ── 2. Image receive timeout guard ───────────────────────────────────────
  if (receivingImage && (now - imageStartTime > IMAGE_TIMEOUT_MS)) {
    Serial.printf("[IMG] Timeout! Got %d/%d chunks\n",
                  receivedChunks, expectedChunks);
    lcdPrint("Image Timeout", String(receivedChunks) + "/" + String(expectedChunks));
    totalImagesFailed++;
    resetImageState();
  }

  // ── 3. LoRa receive ───────────────────────────────────────────────────────
  int packetSize = LoRa.parsePacket();
  if (packetSize) {
    String packet = "";
    packet.reserve(packetSize);
    while (LoRa.available()) packet += (char)LoRa.read();

    int rssi = LoRa.packetRssi();
    float snr = LoRa.packetSnr();

    // Only log non-chunk packets fully (chunks are very frequent)
    if (!packet.startsWith("IMG|")) {
      Serial.printf("\n[LORA RX] %d bytes RSSI:%d SNR:%.1f\n",
                    packetSize, rssi, snr);
      Serial.println("          " + packet.substring(0, 120));
    }

    handleLoRaPacket(packet, rssi);
  }
}
