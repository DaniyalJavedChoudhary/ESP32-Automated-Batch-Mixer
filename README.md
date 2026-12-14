# ESP32 Automated Batch Mixing and Neutralization System

Final year project, BS Electrical Engineering, PIEAS (2025–2026). Grade: A+.
Supervisor: Dr. Muhammad Riaz. Co-supervisor: Dr. Ghulam Mustafa.

The system doses two liquids into a tank, mixes and heats them, and monitors pH and temperature.
It runs on an ESP32 with FreeRTOS and sends live data over MQTT to a Node-RED dashboard.

## Result

The first version measured dosed volume with flow sensors and was off by 40% to 186%.
The flow sensors produced false pulses whenever a pump or heater switched, and their calibration changed with the
liquid's viscosity. Dosing feedback was moved to ultrasonic level measurement, flow interrupts were blocked during
switching, and the pH probe was read with trimmed-mean sampling. The dosing error came down to within ±2%.

## Hardware

- ESP32 (ESP-IDF 5.1)
- Two diaphragm pumps, a heater relay and a 24 V DC stirrer motor with encoder (L298N driver)
- Ultrasonic level sensor, two YF-S201 flow sensors, DS18B20 temperature sensor, analog pH probe

## Firmware

Nine FreeRTOS tasks, started from `startup_task`:

| Task | Job |
|---|---|
| `startup` | Initialises NVS, Wi-Fi and MQTT, then starts the other tasks |
| `wifi` | Keeps the Wi-Fi connection up |
| `pumps` | Runs the two dosing pumps for a requested volume |
| `us_sensor` | Reads the ultrasonic level sensor (every 50 ms while dosing, 500 ms otherwise) and stops dosing at the target level |
| `flow` | Counts flow-sensor pulses for flow-rate display |
| `heater` | On/off heater control with hysteresis; keeps the heater off without a valid temperature reading or Wi-Fi |
| `ph` | Takes 60 readings, drops the 15 highest and 15 lowest, and smooths the result |
| `ds18b20` | Reads the temperature sensor |
| `motor` | PI speed control of the stirrer motor using encoder feedback |

MQTT topics start with `mixer/` (for example `mixer/actuators/pumps/quantity`, `mixer/actuators/heater/setpoint`).

## Repository layout

```
firmware/    ESP-IDF project (main/main.c holds the tasks)
node-red/    Node-RED dashboard flow (flows.json)
```

## Build

1. Install ESP-IDF 5.1.
2. Set your Wi-Fi name and password in `firmware/main/main.c` (`WIFI_SSID`, `WIFI_PASS`).
3. Build and flash:

```
cd firmware
idf.py set-target esp32
idf.py build flash monitor
```

4. Import `node-red/flows.json` into Node-RED and point the MQTT node at the same broker.

The firmware uses the public broker `broker.emqx.io` by default. Change `MQTT_BROKER_URI` in `main.c` to use your own.
