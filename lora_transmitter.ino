/*
 * ============================================================
 *  SIBOL SMART GARDEN — LORA TRANSMITTER
 * ============================================================
 *  Sensors  : Soil (Modbus RS485), DHT11, ESP32-CAM (UART)
 *  Radio    : LoRa SX1276/SX1278
 *  No WiFi  : ID derived from eFuse MAC
 *
 *  Sends to receiver:
 *    - Sensor packets  (JSON, every 10 s)
 *    - Image chunks    (pipe-delimited, on demand)
 *
 *  Receives from receiver:
 *    - Pump commands   ("CMD|{state:on/off/auto}")
 *
 *  Pin Map
 *  -------
 *  LoRa  : SS=5  RST=14  DIO0=2
 *  UART2 : RX=33 TX=32   (ESP32-CAM)
 *  UART1 : RX=16 TX=17   (Modbus RS485)
 *  DERE  : 4             (RS485 direction)
 *  DHT11 : 13
 *  PUMP  : 25  (active LOW)
 *  LCD   : SDA=27  SCL=26
 * ============================================================
 */

#include <SPI.h>
#include <LoRa.h>
#include <Wire.h>
#include <LiquidCrystal_I2C.h>
#include <ModbusMaster.h>
#include <DHT.h>
#include <ArduinoJson.h>

// ─── LoRa Pins ───────────────────────────────────────────────────────────────
#define LORA_SS    5
#define LORA_RST   14
#define LORA_DIO0  2
#define LORA_BAND  915E6        // Change to 433E6 or 868E6 for your region

// ─── LoRa Image Chunking ─────────────────────────────────────────────────────
#define CHUNK_SIZE          180  // base64 chars per chunk
#define LORA_INTER_CHUNK_MS  50  // delay between chunks (duty cycle)
#define LORA_INTER_PKT_MS    20  // delay between non-image packets

// ─── Hardware Pins ───────────────────────────────────────────────────────────
#define RXD2      33
#define TXD2      32
#define RXD1      16
#define TXD1      17
#define DERE       4
#define DHT11_PIN 13
#define SDA_PIN   27
#define SCL_PIN   26
#define PUMP_PIN  25
#define RESET_PIN  0

// ─── Pump Thresholds ─────────────────────────────────────────────────────────
#define PUMP_MOISTURE_VERY_DRY   5.0
#define PUMP_MOISTURE_DRY       15.0
#define PUMP_RUN_VERY_DRY_MS    10000UL
#define PUMP_RUN_DRY_MS         15000UL
#define PUMP_COOLDOWN_12HR      43200000UL

// ─── Timing Intervals ────────────────────────────────────────────────────────
#define SOIL_READ_INTERVAL    5000UL
#define DHT_READ_INTERVAL     2000UL
#define LORA_SEND_INTERVAL   10000UL
#define PUMP_CHECK_INTERVAL   1000UL
#define LCD_UPDATE_INTERVAL   5000UL

// ─── Image Receive (from CAM) ────────────────────────────────────────────────
#define IMAGE_RECEIVE_TIMEOUT_MS  20000UL
#define CAM_LINE_BUF_SIZE         1200

// ─── LCD ─────────────────────────────────────────────────────────────────────
LiquidCrystal_I2C lcd(0x27, 16, 2);

// ─── Modbus ──────────────────────────────────────────────────────────────────
ModbusMaster node;

// ─── DHT ─────────────────────────────────────────────────────────────────────
DHT dht11(DHT11_PIN, DHT11);

// ─── Sensor Data ─────────────────────────────────────────────────────────────
float    temperature    = 0;
float    moisture       = 0;
uint16_t salinity       = 0;
uint16_t ec             = 0;
uint16_t nitrogen       = 0;
uint16_t phosphor       = 0;
uint16_t potassium      = 0;
float    ph             = 0;
float    airTemperature = 0;
float    airHumidity    = 0;

// ─── Pump State ──────────────────────────────────────────────────────────────
enum PumpMode { PUMP_MODE_AUTO, PUMP_MODE_MANUAL };
PumpMode      pumpMode         = PUMP_MODE_AUTO;
bool          pumpRunning      = false;
unsigned long pumpStartTime    = 0;
unsigned long pumpRunDuration  = 0;
unsigned long lastDryCooldown  = 0;

// ─── Image (CAM → TX) ────────────────────────────────────────────────────────
String   base64ImageString    = "";
bool     receivingImage       = false;
bool     imageReady           = false;
uint32_t expectedBase64Length = 0;
unsigned long imageReceiveStartTime = 0;
int      lastImagePercent     = 0;

static char _camLineBuf[CAM_LINE_BUF_SIZE];
static int  _camLineLen = 0;

// ─── Timers ──────────────────────────────────────────────────────────────────
unsigned long previousSoilRead  = 0;
unsigned long previousDHTRead   = 0;
unsigned long previousLoraSend  = 0;
unsigned long previousPumpCheck = 0;
unsigned long previousLCDUpdate = 0;

// ─── Sensor Online Flags ─────────────────────────────────────────────────────
bool soilSensorOnline = true;
bool dhtSensorOnline  = true;

// ─── Cached ESP ID ───────────────────────────────────────────────────────────
String espID = "";

// =============================================================================
//  UTILITY
// =============================================================================

String getESP32ID() {
  if (espID.length() > 0) return espID;
  uint64_t chipid = ESP.getEfuseMac();
  char id[20];
  snprintf(id, sizeof(id), "ESP-%04X%08X",
           (uint16_t)(chipid >> 32),
           (uint32_t)chipid);
  espID = String(id);
  return espID;
}

void lcdPrint(String line1, String line2) {
  lcd.clear();
  lcd.setCursor(0, 0); lcd.print(line1.substring(0, 16));
  lcd.setCursor(0, 1); lcd.print(line2.substring(0, 16));
}

// =============================================================================
//  MODBUS RS485
// =============================================================================

void preTransmission()  { digitalWrite(DERE, HIGH); }
void postTransmission() { digitalWrite(DERE, LOW);  }

void readSoilSensor() {
  if (!soilSensorOnline) return;
  uint8_t result = node.readHoldingRegisters(0x0000, 8);
  if (result == node.ku8MBSuccess) {
    temperature = node.getResponseBuffer(0) / 10.0;
    moisture    = node.getResponseBuffer(1) / 10.0;
    salinity    = node.getResponseBuffer(2);
    ec          = node.getResponseBuffer(3);
    nitrogen    = node.getResponseBuffer(4);
    phosphor    = node.getResponseBuffer(5);
    potassium   = node.getResponseBuffer(6);
    ph          = node.getResponseBuffer(7) / 100.0;
    Serial.printf("[SOIL] T:%.1f M:%.1f pH:%.2f EC:%d N:%d P:%d K:%d\n",
                  temperature, moisture, ph, ec, nitrogen, phosphor, potassium);
  } else {
    Serial.println("[SOIL] Read failed — sensor offline");
    soilSensorOnline = false;
  }
}

// =============================================================================
//  DHT11
// =============================================================================

void readDHT11() {
  if (!dhtSensorOnline) return;
  float h = dht11.readHumidity();
  float t = dht11.readTemperature();
  if (isnan(h) || isnan(t)) {
    Serial.println("[DHT] Read failed — sensor offline");
    dhtSensorOnline = false;
  } else {
    airHumidity    = h;
    airTemperature = t;
    Serial.printf("[DHT] T:%.1f H:%.1f\n", airTemperature, airHumidity);
  }
}

// =============================================================================
//  PUMP
// =============================================================================

void pumpOn() {
  if (!pumpRunning) {
    digitalWrite(PUMP_PIN, LOW);
    pumpRunning   = true;
    pumpStartTime = millis();
    Serial.println("[PUMP] ON");
    lcdPrint("Pump: ON", "M:" + String(moisture, 1) + "%");
  }
}

void pumpOff() {
  if (pumpRunning) {
    digitalWrite(PUMP_PIN, HIGH);
    pumpRunning = false;
    Serial.println("[PUMP] OFF");
    lcdPrint("Pump: OFF", "M:" + String(moisture, 1) + "%");
  }
}

void updatePumpAuto() {
  if (pumpMode != PUMP_MODE_AUTO) return;
  unsigned long now = millis();

  if (pumpRunning) {
    if (now - pumpStartTime >= pumpRunDuration) {
      Serial.println("[PUMP] Auto cycle complete");
      pumpOff();
    }
    return;
  }

  if (moisture > PUMP_MOISTURE_DRY) return;

  if (moisture < PUMP_MOISTURE_VERY_DRY) {
    Serial.printf("[PUMP] Very dry (%.1f%%) → 10s water\n", moisture);
    pumpRunDuration = PUMP_RUN_VERY_DRY_MS;
    pumpOn();
    return;
  }

  // Dry range with cooldown
  if (now >= lastDryCooldown) {
    Serial.printf("[PUMP] Dry (%.1f%%) → 15s water, 12h cooldown\n", moisture);
    pumpRunDuration = PUMP_RUN_DRY_MS;
    lastDryCooldown = now + PUMP_COOLDOWN_12HR;
    pumpOn();
  } else {
    unsigned long rem = (lastDryCooldown - now) / 1000UL;
    Serial.printf("[PUMP] Dry but cooldown active — %lus remain\n", rem);
  }
}

// =============================================================================
//  LORA — SEND SENSOR PACKET
// =============================================================================

void sendSensorDataLoRa() {
  StaticJsonDocument<300> doc;
  doc["id"]   = getESP32ID();
  doc["type"] = "sensor";
  doc["st"]   = String(temperature, 1);
  doc["sm"]   = String(moisture, 1);
  doc["ph"]   = String(ph, 2);
  doc["ec"]   = ec;
  doc["n"]    = nitrogen;
  doc["p"]    = phosphor;
  doc["k"]    = potassium;
  doc["at"]   = String(airTemperature, 1);
  doc["ah"]   = String(airHumidity, 1);
  doc["pump"] = pumpRunning ? "ON" : "OFF";
  doc["pmod"] = (pumpMode == PUMP_MODE_AUTO) ? "AUTO" : "MANUAL";

  String packet;
  serializeJson(doc, packet);

  Serial.println("[LORA TX] Sensor: " + packet);
  lcdPrint("LoRa TX Sensor", "M:" + String(moisture, 1) + "%");

  LoRa.beginPacket();
  LoRa.print(packet);
  LoRa.endPacket();
  delay(LORA_INTER_PKT_MS);
}

// =============================================================================
//  LORA — SEND IMAGE IN CHUNKS
// =============================================================================
/*
 *  Protocol:
 *    1. img_start JSON  → tells receiver total size + chunk count
 *    2. N × "IMG|<id>|<idx>|<total>|<data>" packets
 *    3. img_end   JSON  → triggers reassembly + API upload on receiver
 */

void sendImageLoRa() {
  if (!imageReady || base64ImageString.length() == 0) return;

  uint32_t totalLen    = base64ImageString.length();
  uint32_t totalChunks = (totalLen + CHUNK_SIZE - 1) / CHUNK_SIZE;
  String   myID        = getESP32ID();

  Serial.printf("[LORA TX] Image: %d chars → %d chunks\n",
                totalLen, totalChunks);
  lcdPrint("Sending Image", String(totalChunks) + " chunks");

  // ── 1. START packet ──────────────────────────────────────────────────────
  StaticJsonDocument<128> startDoc;
  startDoc["id"]     = myID;
  startDoc["type"]   = "img_start";
  startDoc["total"]  = totalLen;
  startDoc["chunks"] = totalChunks;
  String startPkt;
  serializeJson(startDoc, startPkt);

  LoRa.beginPacket();
  LoRa.print(startPkt);
  LoRa.endPacket();
  delay(100); // Give receiver time to prepare buffer

  // ── 2. CHUNK packets ─────────────────────────────────────────────────────
  for (uint32_t i = 0; i < totalChunks; i++) {
    uint32_t offset = i * CHUNK_SIZE;
    String   chunk  = base64ImageString.substring(offset,
                                                   offset + CHUNK_SIZE);

    // "IMG|<id>|<chunkIdx>|<totalChunks>|<base64data>"
    String pkt = "IMG|" + myID
               + "|" + String(i)
               + "|" + String(totalChunks)
               + "|" + chunk;

    LoRa.beginPacket();
    LoRa.print(pkt);
    LoRa.endPacket();

    // Progress every 10 chunks
    if (i % 10 == 0) {
      int pct = (i * 100) / totalChunks;
      Serial.printf("[LORA TX] Image %d%% (%d/%d)\n", pct, i, totalChunks);
      lcdPrint("Image TX", String(pct) + "% " + String(i) + "/" + String(totalChunks));
    }

    delay(LORA_INTER_CHUNK_MS);

    // Check for incoming CMD while sending (non-blocking peek)
    // We yield every 50 chunks to stay responsive
    if (i % 50 == 0 && i > 0) {
      int incoming = LoRa.parsePacket();
      if (incoming) {
        String cmd = "";
        while (LoRa.available()) cmd += (char)LoRa.read();
        Serial.println("[LORA RX] Mid-image CMD (queued): " + cmd);
        // We note it but finish the image first — pump safety
      }
    }
  }

  // ── 3. END packet ────────────────────────────────────────────────────────
  StaticJsonDocument<96> endDoc;
  endDoc["id"]   = myID;
  endDoc["type"] = "img_end";
  endDoc["len"]  = totalLen;
  String endPkt;
  serializeJson(endDoc, endPkt);

  LoRa.beginPacket();
  LoRa.print(endPkt);
  LoRa.endPacket();

  Serial.println("[LORA TX] Image complete");
  lcdPrint("Image Sent!", String(totalChunks) + " chunks OK");

  // ── Reset image state ────────────────────────────────────────────────────
  base64ImageString    = "";
  imageReady           = false;
  expectedBase64Length = 0;
  lastImagePercent     = 0;
  _camLineLen          = 0;

  // Resume sensor sends immediately
  previousLoraSend = millis();
}

// =============================================================================
//  LORA — RECEIVE COMMANDS FROM RECEIVER
// =============================================================================

void checkLoRaCommands() {
  int packetSize = LoRa.parsePacket();
  if (!packetSize) return;

  String packet = "";
  packet.reserve(packetSize);
  while (LoRa.available()) packet += (char)LoRa.read();

  int rssi = LoRa.packetRssi();
  Serial.printf("[LORA RX] %d bytes RSSI:%d | %s\n",
                packetSize, rssi, packet.substring(0, 60).c_str());

  if (!packet.startsWith("CMD|")) return;

  // Strip "CMD|" prefix → JSON payload
  String json = packet.substring(4);

  StaticJsonDocument<128> doc;
  DeserializationError err = deserializeJson(doc, json);
  if (err) {
    Serial.println("[CMD] JSON parse error: " + String(err.c_str()));
    return;
  }

  String state = doc["state"] | "";

  if (state == "on") {
    Serial.println("[CMD] Remote → Pump ON (manual)");
    pumpMode = PUMP_MODE_MANUAL;
    pumpOn();

  } else if (state == "off") {
    Serial.println("[CMD] Remote → Pump OFF (manual)");
    pumpMode = PUMP_MODE_MANUAL;
    pumpOff();

  } else if (state == "auto") {
    Serial.println("[CMD] Remote → Pump AUTO");
    pumpMode = PUMP_MODE_AUTO;
    lcdPrint("Pump: AUTO", "Mode restored");

  } else {
    Serial.println("[CMD] Unknown state: " + state);
  }
}

// =============================================================================
//  ESP32-CAM UART — RECEIVE IMAGE
// =============================================================================

void resetImageState() {
  receivingImage       = false;
  imageReady           = false;
  base64ImageString    = "";
  expectedBase64Length = 0;
  lastImagePercent     = 0;
  _camLineLen          = 0;
  previousLoraSend     = millis(); // Resume sensor sends
}

void processCAMLine(const String& line) {

  if (line.startsWith("IMAGE_BASE64_START,")) {
    base64ImageString    = "";
    expectedBase64Length = line.substring(19).toInt();
    base64ImageString.reserve(expectedBase64Length + 64);
    imageReady            = false;
    receivingImage        = true;
    lastImagePercent      = 0;
    imageReceiveStartTime = millis();
    Serial.printf("[CAM] Image start, expect %d chars\n", expectedBase64Length);
    Serial2.println("ACK");

  } else if (line.startsWith("IMAGE_BASE64_END")) {
    receivingImage       = false;
    uint32_t receivedLen = base64ImageString.length();
    bool     complete    = (receivedLen >= expectedBase64Length * 0.98);

    Serial.printf("[CAM] End: got %d/%d chars, complete=%d\n",
                  receivedLen, expectedBase64Length, complete);

    if (receivedLen > 0 && base64ImageString.startsWith("/9j/") && complete) {
      imageReady = true;
      Serial.println("[CAM] Image verified — ready for LoRa TX");
    } else {
      const char* reason = !base64ImageString.startsWith("/9j/") ? "Bad JPEG header"
                         : !complete                              ? "Too short"
                                                                  : "Unknown";
      Serial.printf("[CAM] Image invalid (%s) — RETRY\n", reason);
      Serial2.println("RETRY");
      resetImageState();
    }
    Serial2.println("ACK");

  } else if (line.startsWith("ERROR:")) {
    Serial.println("[CAM] Error: " + line);
    resetImageState();

  } else if (receivingImage) {
    base64ImageString    += line;
    imageReceiveStartTime = millis();
    Serial2.println("ACK");

    if (expectedBase64Length > 0) {
      int pct = (base64ImageString.length() * 100) / expectedBase64Length;
      if (pct != lastImagePercent && pct % 10 == 0) {
        Serial.printf("[CAM] RX %d%% (%d/%d)\n",
                      pct, base64ImageString.length(), expectedBase64Length);
        lastImagePercent = pct;
      }
    }
  }
}

void processCAMData() {
  // Timeout guard
  if (receivingImage &&
      (millis() - imageReceiveStartTime > IMAGE_RECEIVE_TIMEOUT_MS)) {
    Serial.println("[CAM] Timeout — RETRY");
    Serial2.println("RETRY");
    resetImageState();
    return;
  }

  while (Serial2.available()) {
    char c = Serial2.read();
    if (c == '\n') {
      if (_camLineLen > 0 && _camLineBuf[_camLineLen - 1] == '\r')
        _camLineLen--;
      _camLineBuf[_camLineLen] = '\0';
      if (_camLineLen > 0) processCAMLine(String(_camLineBuf));
      _camLineLen = 0;
    } else {
      if (_camLineLen < CAM_LINE_BUF_SIZE - 1) {
        _camLineBuf[_camLineLen++] = c;
      } else {
        // Buffer overflow — flush and continue
        _camLineBuf[_camLineLen] = '\0';
        if (receivingImage) base64ImageString += String(_camLineBuf);
        _camLineLen = 0;
        _camLineBuf[_camLineLen++] = c;
      }
    }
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
  lcdPrint("Sibol TX", "Booting...");
  Serial.println("\n===== SIBOL TX BOOT =====");

  // Pump
  pinMode(PUMP_PIN, OUTPUT);
  digitalWrite(PUMP_PIN, HIGH); // OFF (active LOW)
  pumpRunning = false;
  pumpMode    = PUMP_MODE_AUTO;

  // LoRa
  LoRa.setPins(LORA_SS, LORA_RST, LORA_DIO0);
  if (!LoRa.begin(LORA_BAND)) {
    Serial.println("LoRa init FAILED!");
    lcdPrint("LoRa FAILED", "Check wiring");
    while (true) { delay(1000); }
  }
  LoRa.setSpreadingFactor(10);     // SF10: good range/speed balance
  LoRa.setSignalBandwidth(125E3);
  LoRa.setCodingRate4(5);
  LoRa.enableCrc();
  Serial.println("LoRa OK");

  // CAM UART
  Serial2.begin(115200, SERIAL_8N1, RXD2, TXD2);
  Serial.println("CAM UART: RX=GPIO33 TX=GPIO32");

  // Modbus RS485
  pinMode(DERE, OUTPUT);
  digitalWrite(DERE, LOW);
  Serial1.begin(9600, SERIAL_8N1, RXD1, TXD1);
  node.begin(1, Serial1);
  node.preTransmission(preTransmission);
  node.postTransmission(postTransmission);
  Serial.println("Modbus: RX=GPIO16 TX=GPIO17");

  // DHT11
  dht11.begin();
  Serial.println("DHT11: GPIO13");

  Serial.printf("Device ID : %s\n", getESP32ID().c_str());
  Serial.println("=========================\n");

  lcdPrint("Sibol TX Ready", getESP32ID().substring(0, 16));
  delay(2000);
}

// =============================================================================
//  LOOP
// =============================================================================

void loop() {
  unsigned long now = millis();

  // ── 1. Always check for incoming pump commands from receiver ──────────────
  //    (LoRa is half-duplex — we poll between TX windows)
  if (!receivingImage && !imageReady) {
    checkLoRaCommands();
  }

  // ── 2. Receive image from CAM ─────────────────────────────────────────────
  processCAMData();

  // ── 3. If image is ready, send it over LoRa (highest priority) ───────────
  if (imageReady) {
    sendImageLoRa();
    return; // Restart loop after image TX
  }

  // ── 4. Normal sensor + LoRa cycle (only when not handling image) ──────────
  if (!receivingImage) {

    if (now - previousSoilRead >= SOIL_READ_INTERVAL) {
      previousSoilRead = now;
      readSoilSensor();
    }

    if (now - previousDHTRead >= DHT_READ_INTERVAL) {
      previousDHTRead = now;
      readDHT11();
    }

    if (now - previousLoraSend >= LORA_SEND_INTERVAL) {
      previousLoraSend = now;
      sendSensorDataLoRa();
    }

    if (now - previousLCDUpdate >= LCD_UPDATE_INTERVAL) {
      previousLCDUpdate = now;
      String pumpStr = pumpRunning
                       ? (pumpMode == PUMP_MODE_AUTO ? "AUTO ON" : "MAN ON")
                       : (pumpMode == PUMP_MODE_AUTO ? "AUTO OFF" : "MAN OFF");
      lcdPrint("Sibol TX", pumpStr);
    }
  }

  // ── 5. Pump auto logic — always runs ────────────────────────────────────
  if (now - previousPumpCheck >= PUMP_CHECK_INTERVAL) {
    previousPumpCheck = now;
    updatePumpAuto();
  }
}
