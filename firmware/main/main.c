#include <stdio.h>
#include <string.h>
#include <inttypes.h>
#include <math.h>
#include <stdbool.h>
#include <stdatomic.h>

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "freertos/event_groups.h"

#include "driver/gpio.h"
#include "driver/ledc.h"

#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_log.h"
#include "nvs_flash.h"
#include "mqtt_client.h"
#include "esp_adc/adc_oneshot.h"
#include "esp_adc/adc_cali.h"
#include "esp_adc/adc_cali_scheme.h"
#include "ds18x20.h"

#include "cJSON.h"
#include "ultrasonic.h"

/* ===================================================================
 * APPLICATION CONSTANTS AND CONFIGURATION (MISRA C Compliant)
 * =================================================================== */

static const char *TAG = "WEB";

/* -------- Pump GPIO Configuration -------- */
#define PUMP1_GPIO              (18U)
#define PUMP2_GPIO              (19U)
#define PUMP_ACTIVE_LEVEL       (0U)
#define PUMP_OPEN_DRAIN         (1U)

/* -------- Flow Sensor Configuration -------- */
#define FLOW1_GPIO              GPIO_NUM_17   /* Tank 1 — Pump 1 */
#define FLOW2_GPIO              GPIO_NUM_16   /* Tank 2 — Pump 2 */
#define FLOW_GPIO               FLOW1_GPIO    /* backward-compat alias */
/* YF-S201 calibration: Empirically determined from testing
   1466 pulses yielded 105 ml of water -> 1466 / 0.105 = 13966.6 pulses/L */
#define PULSES_PER_LITER        (13967.0f)
#define MEASURE_INTERVAL_MS     (2000U)

/* -------- Ultrasonic Sensor Configuration -------- */
#define US_TANK_HEIGHT_CM       (12.0f)
#define US_TANK_SURFACE_AREA    (198.81f)
#define US_MEASURE_MAX_CM       (400U)
#define US_MEASURE_INTERVAL_MS  (500U)    /* Faster 500ms general refresh */
#define US_DOSING_INTERVAL_MS   (50U)     /* 50ms precision sampling during dosing */
#define US_MAX_DISTANCE_CM      (2.0f)    /* Stop when water is 2cm from sensor */
#define US_MAX_LITERS           (3.0f)    /* Stop at 3.0 L to prevent overflow */

/* -------- WiFi STA Configuration -------- */
#define WIFI_SSID               "YOUR_WIFI_SSID"
#define WIFI_PASS               "YOUR_WIFI_PASSWORD"
#define WIFI_MAX_RETRY          (10U)

/* -------- MQTT Configuration -------- */
#define MQTT_BROKER_URI         "mqtt://broker.emqx.io:1883"

/* -------- Heater & Temp Sensor Configuration -------- */
#define HEATER_RELAY_GPIO       (21U)
#define HEATER_ACTIVE_LEVEL     (0U)
#define HEATER_OPEN_DRAIN       (1U)
#define DS18B20_GPIO            (4U)

#define TEMP_DEFAULT_SETPOINT   (70.0f)   /* 40.0 = default setpoint; can be updated via dashboard */

/* -------- pH Sensor Configuration -------- */
#define PH_ADC_CHANNEL          ADC_CHANNEL_6  /* GPIO34 */
#define PH_ADC_ATTEN            ADC_ATTEN_DB_12

/* Rapid Sampling: take 60 fast samples, trim aggressively to reject noise */
#define PH_SAMPLES_PER_READ     60
#define PH_TRIM_COUNT           15   /* Discard 15 lowest + 15 highest, average middle 30 */

/* Moving Average Filter */
#define PH_FILTER_SIZE          150  /* 150-sample moving average */

/* Calibration:
 *   NEUTRAL_VOLTAGE_MV = voltage the probe outputs in pH 7.0 solution (water).
 *   Place probe in water, adjust blue potentiometer until reading stabilises,
 *   then set this to that stable voltage value.
 *   Slope: millivolts per pH unit (negative because voltage rises with pH). */
#define PH_NEUTRAL_VOLTAGE_MV   3025.0f
#define PH_SLOPE                -175.0f

/* Display Stability: only update displayed pH if change exceeds this amount */
#define PH_DEADBAND             0.05f

/* -------- Stirrer Motor Configuration -------- */
/* Motor: 12V brushed DC, 5900 RPM no-load, 11 PPR encoder, L298N H-bridge
 * H-Bridge truth table (L298N):
 *   IN1=1, IN2=0 → Forward    IN1=0, IN2=1 → Reverse
 *   IN1=0, IN2=0 → Coast      IN1=1, IN2=1 → Brake               */
#define MOTOR_IN1_GPIO          (25U)
#define MOTOR_IN2_GPIO          (26U)
#define MOTOR_ENA_GPIO          (27U)   /* PWM pin to L298N ENA */
#define MOTOR_TACHO_ADC_CHANNEL ADC_CHANNEL_7  /* GPIO 35 for tachogenerator */
#define MOTOR_MAX_RPM           (137.2f)
#define MOTOR_CONTROL_MS        (100U)  /* 10 Hz control loop */
/* PI tuning — start conservative, increase Kp if too slow */
#define MOTOR_KP                (5.0f)
#define MOTOR_KI                (2.0f)

/* PWM: 5 kHz, 10-bit (0..1023). Above audible range for brushed DC. */
#define MOTOR_PWM_FREQ          (5000U)
#define MOTOR_PWM_BITS          (10U)
#define MOTOR_PWM_MAX           ((1U << MOTOR_PWM_BITS) - 1U) /* 1023 */
#define MOTOR_PWM_MIN_THRESH    (50U)   /* Below this duty motor cannot spin */
#define MOTOR_RAMP_UP           (50)    /* Max duty increase per cycle (soft start) */
#define MOTOR_RAMP_DOWN         (80)    /* Max duty decrease per cycle (faster stop) */
#define MOTOR_RPM_ALPHA         (0.3f)  /* EMA filter coefficient (lower=smoother) */
#define MOTOR_STALL_TIMEOUT_MS  (2000U) /* No pulses for this long = stall */
#define MOTOR_STALL_MIN_DUTY    (100U)  /* Only check stall above this duty */

/* -------- Task Configuration -------- */
#define TASK_STACK_SIZE         (4096U)
#define STARTUP_TASK_STACK      (8192U)
#define TASK_PRIORITY           (5U)

/* ===================================================================
 * TYPE DEFINITIONS AND STRUCTURES
 * =================================================================== */

typedef struct {
    float last_lpm;
    float last_liters;
    uint32_t last_pulses;
} flow_state_t;

/* ===================================================================
 * GLOBAL STATE VARIABLES (MISRA: minimize global state)
 * =================================================================== */

/* Shared ADC unit for pH and Motor */
static adc_oneshot_unit_handle_t s_adc1_handle = NULL;

/* Flow sensor state (ISR-safe) — one counter per tank */
static atomic_uint_fast32_t s_pulse_count  = ATOMIC_VAR_INIT(0U); /* Tank 1 */
static atomic_uint_fast32_t s_pulse_count2 = ATOMIC_VAR_INIT(0U); /* Tank 2 */

/* Flow state snapshots */
static flow_state_t s_flow_state  = {0.0f, 0.0f, 0U}; /* Tank 1 */
static flow_state_t s_flow_state2 = {0.0f, 0.0f, 0U}; /* Tank 2 */

/* Ultrasonic sensor state */
static uint32_t s_ultrasonic_distance_cm = 0U;
static float s_ultrasonic_litre = 0.0f;

/* Cumulative flow tracking */
static float s_cumulative_liters = 0.0f;

/* Pump state tracking (for reliable state queries in open-drain mode) */
static bool s_pump1_state = false;
static bool s_pump2_state = false;

/* Pump target quantities (liters). 0.0 = no target set */
static float s_pump1_target_liters = 0.0f;
static float s_pump2_target_liters = 0.0f;
static float s_pump1_dispensed   = 0.0f;  /* liters dispensed by pump1 in current batch */
static float s_pump2_dispensed   = 0.0f;  /* liters dispensed by pump2 in current batch */

/* Ultrasonic closed-loop dosing state */
static float s_pump1_start_volume = 0.0f;  /* ultrasonic liters when pump1 started */
static float s_pump2_start_volume = 0.0f;  /* ultrasonic liters when pump2 started */
static bool  s_pump1_dosing = false;       /* true while pump1 is in an active dosing cycle */
static bool  s_pump2_dosing = false;       /* true while pump2 is in an active dosing cycle */

/* Heater & Temperature state */
static float s_current_temp = 0.0f;
static float s_heater_setpoint = TEMP_DEFAULT_SETPOINT;
static bool s_heater_state = false;
static bool s_heater_enabled = false; /* ON/OFF switch from dashboard */
static bool s_temp_valid = false;     /* true after first successful DS18B20 read */
static float s_heater_duty = 0.0f;   /* Current PI duty cycle % (0-100) for MQTT reporting */

/* pH state */
static float s_current_ph   = 0.0f;
static bool  s_ph_connected = false;  /* true when voltage is in valid sensor range */

/* pH moving-average buffer */
static int   s_ph_voltage_buffer[PH_FILTER_SIZE] = {0};
static int   s_ph_buf_idx   = 0;
static int   s_ph_buf_count = 0;  /* valid entries (0 … PH_FILTER_SIZE) */

/* pH deadband state */
static float s_ph_displayed  = 7.0f;
static bool  s_ph_first_reading = true;

/* Stirrer motor state */
static atomic_uint_fast32_t s_motor_pulse_count = ATOMIC_VAR_INIT(0U);
static float  s_motor_filtered_rpm = 0.0f;
static float  s_motor_setpoint_pct = 0.0f;  /* 0-100% from dashboard */
static int    s_motor_current_duty = 0;
static bool   s_motor_enabled = false;
static bool   s_motor_stalled = false;
static int    s_motor_prev_count = 0;
/* Motor PI controller state (inline — same math as heater PI) */
static float  s_motor_pi_integral = 0.0f;
static float  s_motor_pi_prev_out = 0.0f;

/* MQTT */
static esp_mqtt_client_handle_t mqtt_client = NULL;

/* ===================================================================
 * FORWARD DECLARATIONS (MISRA: All functions declared before use)
 * =================================================================== */

/* Flow sensor functions */
static void flow_pulse_isr(void *arg);   /* IRAM_ATTR applied at definition only */
static void flow_pulse2_isr(void *arg);  /* ISR for Tank 2 flow sensor */
static void flow_init(void);
void flow_get_latest(float *out_lpm, uint32_t *out_pulses, float *out_liters);
void flow_task(void *pvParameter);

/* Pump control functions */
static void init_pumps(void);
static esp_err_t pump_set_state(int pump_id, bool on);
static bool pump_get_state(int pump_id);

/* MQTT Integration */
static void heater_set_state(bool on);
static void mqtt_app_start(void);
static void mqtt_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data);

/* WiFi functions */
static void wifi_event_handler(void *arg, esp_event_base_t event_base,
                               int32_t event_id, void *event_data);
static void wifi_init_sta(void);

/* Motor control functions */
static void motor_init(void);
static void motor_set_pwm(int duty);
static void motor_set_direction(bool forward);
static void motor_brake(void);
static void motor_stop(void);
static void motor_task(void *pvParameter);

/* Initialization and task functions */
static void startup_task(void *pvParameter);
static void wifi_task(void *pvParameter);
static void pumps_task(void *pvParameter);
static void us_sensor_task(void *pvParameter);
static void heater_control_task(void *pvParameter);
static void ph_sensor_task(void *pvParameter);
static void ds18b20_task(void *pvParameter);

/* ===================================================================
 * PUMP CONTROL IMPLEMENTATION
 * =================================================================== */

/**
 * @brief Initialize pump GPIO pins
 * 
 * Configures GPIO pins for pump control, ensuring they start in the OFF state.
 * Handles both standard and open-drain driver configurations.
 */
static void init_pumps(void)
{
    /* Reset pins to known state, then configure as outputs */
    gpio_reset_pin((gpio_num_t)PUMP1_GPIO);
    gpio_reset_pin((gpio_num_t)PUMP2_GPIO);

    gpio_config_t io_conf = {
        .mode = GPIO_MODE_OUTPUT,
        .pin_bit_mask = (1ULL << PUMP1_GPIO) | (1ULL << PUMP2_GPIO),
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type = GPIO_INTR_DISABLE
    };
    
    esp_err_t ret = gpio_config(&io_conf);
    if (ret != ESP_OK) {
        ESP_LOGE(TAG, "Failed to configure pump GPIO: %s", esp_err_to_name(ret));
        return;
    }

    /* Ensure pumps are OFF by default using configured active level */
    int off_level = (PUMP_ACTIVE_LEVEL == 0U) ? 1 : 0;
    
    if ((PUMP_OPEN_DRAIN == 1U) && (PUMP_ACTIVE_LEVEL == 0U)) {
        /* For open-drain low-side drivers, leave pins as inputs (released) */
        (void)gpio_set_direction((gpio_num_t)PUMP1_GPIO, GPIO_MODE_INPUT);
        (void)gpio_set_direction((gpio_num_t)PUMP2_GPIO, GPIO_MODE_INPUT);
    } else {
        (void)gpio_set_level((gpio_num_t)PUMP1_GPIO, off_level);
        (void)gpio_set_level((gpio_num_t)PUMP2_GPIO, off_level);
    }

    ESP_LOGI(TAG, "Pumps initialized (GPIO %u, %u)", (unsigned)PUMP1_GPIO, (unsigned)PUMP2_GPIO);
}

/**
 * @brief Initialize flow sensor GPIO and ISR
 * 
 * Configures the flow sensor input pin and registers the ISR handler
 * for pulse counting.
 */
static void flow_init(void)
{
    /* Configure Tank 1 flow sensor (FLOW1_GPIO) */
    gpio_config_t io_conf = {
        .pin_bit_mask = (1ULL << FLOW1_GPIO),
        .mode = GPIO_MODE_INPUT,
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_ENABLE,
        .intr_type = GPIO_INTR_POSEDGE
    };
    esp_err_t ret = gpio_config(&io_conf);
    if (ret != ESP_OK) {
        ESP_LOGE(TAG, "Failed to configure FLOW1 GPIO: %s", esp_err_to_name(ret));
        return;
    }

    /* Configure Tank 2 flow sensor (FLOW2_GPIO) */
    io_conf.pin_bit_mask = (1ULL << FLOW2_GPIO);
    ret = gpio_config(&io_conf);
    if (ret != ESP_OK) {
        ESP_LOGE(TAG, "Failed to configure FLOW2 GPIO: %s", esp_err_to_name(ret));
        return;
    }

    ret = gpio_install_isr_service(0U);
    if (ret != ESP_OK && ret != ESP_ERR_INVALID_STATE) {
        ESP_LOGE(TAG, "Failed to install ISR service: %s", esp_err_to_name(ret));
        return;
    }

    ret = gpio_isr_handler_add(FLOW1_GPIO, flow_pulse_isr, NULL);
    if (ret != ESP_OK) {
        ESP_LOGE(TAG, "Failed to add ISR handler (FLOW1): %s", esp_err_to_name(ret));
    }

    ret = gpio_isr_handler_add(FLOW2_GPIO, flow_pulse2_isr, NULL);
    if (ret != ESP_OK) {
        ESP_LOGE(TAG, "Failed to add ISR handler (FLOW2): %s", esp_err_to_name(ret));
    }

    ESP_LOGI(TAG, "Flow sensors initialized: Tank1=GPIO%d, Tank2=GPIO%d",
             FLOW1_GPIO, FLOW2_GPIO);
}

/**
 * @brief Set pump state (ON/OFF)
 * 
 * @param pump_id ID of pump (1 or 2)
 * @param on True for ON, false for OFF
 * @return ESP_OK on success, ESP_FAIL if invalid pump_id
 */
static esp_err_t pump_set_state(int pump_id, bool on)
{
    uint32_t gpio_num;
    
    if (pump_id == 1) {
        gpio_num = PUMP1_GPIO;
    } else if (pump_id == 2) {
        gpio_num = PUMP2_GPIO;
    } else {
        ESP_LOGE(TAG, "pump_set_state: invalid pump_id %d", pump_id);
        return ESP_FAIL;
    }

    /* Calculate physical GPIO level based on configured active level */
    int active = (PUMP_ACTIVE_LEVEL != 0U) ? 1 : 0;
    int level = on ? active : (1 - active);

    /* Handle open-drain release mode if configured and active-low hardware */
    if ((PUMP_OPEN_DRAIN == 1U) && (PUMP_ACTIVE_LEVEL == 0U)) {
        if (on) {
            /* drive low to turn pump ON */
            (void)gpio_set_direction((gpio_num_t)gpio_num, GPIO_MODE_OUTPUT);
            (void)gpio_set_level((gpio_num_t)gpio_num, 0);
        } else {
            /* release line to turn pump OFF */
            (void)gpio_set_direction((gpio_num_t)gpio_num, GPIO_MODE_INPUT);
        }
    } else {
        /* Re-assert direction before setting level to be robust */
        (void)gpio_set_direction((gpio_num_t)gpio_num, GPIO_MODE_OUTPUT);
        (void)gpio_set_level((gpio_num_t)gpio_num, level);
    }

    int read = gpio_get_level((gpio_num_t)gpio_num);
    if (read != level) {
        ESP_LOGW(TAG, "pump_set_state: mismatch for pump %d gpio %u set=%d read=%d - retrying", pump_id, (unsigned)gpio_num, level, read);
        /* If we tried to set HIGH and it read LOW, try enabling internal pull-up */
        if (level == 1) {
            (void)gpio_set_pull_mode((gpio_num_t)gpio_num, GPIO_PULLUP_ONLY);
            vTaskDelay(pdMS_TO_TICKS(10));
            (void)gpio_set_level((gpio_num_t)gpio_num, level);
            vTaskDelay(pdMS_TO_TICKS(10));
            read = gpio_get_level((gpio_num_t)gpio_num);
            (void)gpio_set_pull_mode((gpio_num_t)gpio_num, GPIO_FLOATING);
        }
        if (read != level) {
            ESP_LOGW(TAG, "pump_set_state: mismatch after retry for pump %d gpio %u set=%d read=%d", pump_id, (unsigned)gpio_num, level, read);
        }
    }
    if (on) {
        /* reset cumulative on pump start */
        s_cumulative_liters = 0.0f;
    }
    
    /* Update software state tracking */
    if (pump_id == 1) {
        s_pump1_state = on;
    } else if (pump_id == 2) {
        s_pump2_state = on;
    }
    
    ESP_LOGI(TAG, "pump_set_state: pump %d -> %s (gpio %u level=%d)", pump_id, on ? "ON" : "OFF", (unsigned)gpio_num, read);
    return ESP_OK;
}

/**
 * @brief Get current pump state
 * 
 * @param pump_id ID of pump (1 or 2)
 * @return True if pump is ON, false if OFF
 */
static bool pump_get_state(int pump_id)
{
    if (pump_id == 1) {
        return s_pump1_state;
    } else if (pump_id == 2) {
        return s_pump2_state;
    } else {
        ESP_LOGE(TAG, "pump_get_state: invalid pump_id %d", pump_id);
        return false;
    }
}


/* ===================================================================
 * MQTT IMPLEMENTATION
 * =================================================================== */

static void mqtt_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data)
{
    esp_mqtt_event_handle_t event = event_data;
    switch ((esp_mqtt_event_id_t)event_id) {
        case MQTT_EVENT_CONNECTED:
            ESP_LOGI(TAG, "MQTT_EVENT_CONNECTED");
            /* Subscribe to actuator control topics only */
            esp_mqtt_client_subscribe(mqtt_client, "mixer/actuators/pumps", 1);
            esp_mqtt_client_subscribe(mqtt_client, "mixer/actuators/pumps/quantity", 1);
            esp_mqtt_client_subscribe(mqtt_client, "mixer/actuators/heater/setpoint", 1);
            esp_mqtt_client_subscribe(mqtt_client, "mixer/actuators/heater/state", 1);
            esp_mqtt_client_subscribe(mqtt_client, "mixer/actuators/motor/speed", 1);
            esp_mqtt_client_subscribe(mqtt_client, "mixer/actuators/motor/state", 1);
            break;
        case MQTT_EVENT_DISCONNECTED:
            ESP_LOGI(TAG, "MQTT_EVENT_DISCONNECTED");
            break;
        case MQTT_EVENT_DATA:
            ESP_LOGI(TAG, "MQTT_EVENT_DATA");
            if (strncmp(event->topic, "mixer/actuators/pumps", event->topic_len) == 0) {
                char buf[128] = {0};
                size_t len = event->data_len < sizeof(buf) - 1 ? event->data_len : sizeof(buf) - 1;
                strncpy(buf, event->data, len);
                cJSON *json = cJSON_Parse(buf);
                if (json != NULL) {
                    cJSON *pump = cJSON_GetObjectItem(json, "pump");
                    cJSON *state = cJSON_GetObjectItem(json, "state");
                    if (pump && state) {
                        bool on = (strcmp(state->valuestring, "ON") == 0);
                        pump_set_state(pump->valueint, on);
                    }
                    cJSON_Delete(json);
                }
            } else if (strncmp(event->topic, "mixer/actuators/pumps/quantity", event->topic_len) == 0) {
                /* payload: {"pump":1,"liters":2.5}  – sets target and starts pump */
                char buf[128] = {0};
                size_t len = event->data_len < sizeof(buf) - 1 ? event->data_len : sizeof(buf) - 1;
                strncpy(buf, event->data, len);
                cJSON *json = cJSON_Parse(buf);
                if (json != NULL) {
                    cJSON *jpump  = cJSON_GetObjectItem(json, "pump");
                    cJSON *jliters = cJSON_GetObjectItem(json, "liters");
                    if (jpump && jliters) {
                        int   pid = jpump->valueint;
                        float qty = (float)jliters->valuedouble;
                        if (pid == 1) {
                            /* Sequential dosing: reject if pump2 is currently dosing */
                            if (s_pump2_dosing) {
                                ESP_LOGW(TAG, "Pump1 rejected: Pump2 is currently dosing. Wait for it to finish.");
                                if (mqtt_client) {
                                    esp_mqtt_client_publish(mqtt_client, "mixer/status/pump1",
                                        "{\"state\":\"rejected\",\"reason\":\"pump2_active\"}", 0, 1, 0);
                                }
                            } else {
                                s_pump1_target_liters = qty;
                                s_pump1_dispensed = 0.0f;
                                if (qty > 0.0f) {
                                    s_pump1_start_volume = s_ultrasonic_litre; /* snapshot current volume */
                                    s_pump1_dosing = true;
                                    pump_set_state(1, true);
                                    ESP_LOGI(TAG, "Pump1 started, target %.2f L (start vol: %.2f L)",
                                             qty, s_pump1_start_volume);
                                }
                            }
                        } else if (pid == 2) {
                            /* Sequential dosing: reject if pump1 is currently dosing */
                            if (s_pump1_dosing) {
                                ESP_LOGW(TAG, "Pump2 rejected: Pump1 is currently dosing. Wait for it to finish.");
                                if (mqtt_client) {
                                    esp_mqtt_client_publish(mqtt_client, "mixer/status/pump2",
                                        "{\"state\":\"rejected\",\"reason\":\"pump1_active\"}", 0, 1, 0);
                                }
                            } else {
                                s_pump2_target_liters = qty;
                                s_pump2_dispensed = 0.0f;
                                if (qty > 0.0f) {
                                    s_pump2_start_volume = s_ultrasonic_litre; /* snapshot current volume */
                                    s_pump2_dosing = true;
                                    pump_set_state(2, true);
                                    ESP_LOGI(TAG, "Pump2 started, target %.2f L (start vol: %.2f L)",
                                             qty, s_pump2_start_volume);
                                }
                            }
                        }
                    }
                    cJSON_Delete(json);
                }
            } else if (strncmp(event->topic, "mixer/actuators/heater/state", event->topic_len) == 0) {
                char buf[128] = {0};
                size_t len = event->data_len < sizeof(buf) - 1 ? event->data_len : sizeof(buf) - 1;
                strncpy(buf, event->data, len);
                
                cJSON *json = cJSON_Parse(buf);
                if (json != NULL && cJSON_IsObject(json)) {
                    cJSON *state = cJSON_GetObjectItem(json, "state");
                    if (state) {
                        if (cJSON_IsBool(state)) {
                            s_heater_enabled = cJSON_IsTrue(state);
                        } else if (cJSON_IsString(state)) {
                            s_heater_enabled = (strcasecmp(state->valuestring, "ON") == 0 || strcasecmp(state->valuestring, "true") == 0 || strcmp(state->valuestring, "1") == 0);
                        }
                    }
                    cJSON_Delete(json);
                } else {
                    if (json != NULL) cJSON_Delete(json);
                    s_heater_enabled = (strcasecmp(buf, "ON") == 0 || strcasecmp(buf, "true") == 0 || strcmp(buf, "1") == 0);
                }
                
                ESP_LOGI(TAG, "Heater %s", s_heater_enabled ? "ENABLED" : "DISABLED");
                if (!s_heater_enabled) {
                    /* Immediately turn OFF relay when disabled (using open-drain helper) */
                    heater_set_state(false);
                }
            } else if (strncmp(event->topic, "mixer/actuators/heater/setpoint", event->topic_len) == 0) {
                char buf[128] = {0};
                size_t len = event->data_len < sizeof(buf) - 1 ? event->data_len : sizeof(buf) - 1;
                strncpy(buf, event->data, len);
                
                cJSON *json = cJSON_Parse(buf);
                if (json != NULL && cJSON_IsObject(json)) {
                    cJSON *val = cJSON_GetObjectItem(json, "value");
                    if (!val) val = cJSON_GetObjectItem(json, "setpoint");
                    if (val) s_heater_setpoint = (float)val->valuedouble;
                    cJSON_Delete(json);
                } else {
                    if (json != NULL) cJSON_Delete(json);
                    s_heater_setpoint = atof(buf);
                }
                ESP_LOGI(TAG, "New heater setpoint: %.2f", s_heater_setpoint);
            } else if (strncmp(event->topic, "mixer/actuators/motor/speed", event->topic_len) == 0) {
                /* Payload: plain number 0-100 (%) or JSON {"value":50} */
                char buf[128] = {0};
                size_t len = event->data_len < sizeof(buf) - 1 ? event->data_len : sizeof(buf) - 1;
                strncpy(buf, event->data, len);
                
                float pct = 0.0f;
                cJSON *json = cJSON_Parse(buf);
                if (json != NULL && cJSON_IsObject(json)) {
                    cJSON *val = cJSON_GetObjectItem(json, "value");
                    if (!val) val = cJSON_GetObjectItem(json, "speed");
                    if (val) pct = (float)val->valuedouble;
                    cJSON_Delete(json);
                } else {
                    if (json != NULL) cJSON_Delete(json);
                    pct = atof(buf);
                }
                
                if (pct < 0.0f) pct = 0.0f;
                if (pct > 100.0f) pct = 100.0f;
                s_motor_setpoint_pct = pct;
                ESP_LOGI(TAG, "Motor speed setpoint: %.1f%%", pct);
            } else if (strncmp(event->topic, "mixer/actuators/motor/state", event->topic_len) == 0) {
                char buf[128] = {0};
                size_t len = event->data_len < sizeof(buf) - 1 ? event->data_len : sizeof(buf) - 1;
                strncpy(buf, event->data, len);
                
                cJSON *json = cJSON_Parse(buf);
                if (json != NULL && cJSON_IsObject(json)) {
                    cJSON *state = cJSON_GetObjectItem(json, "state");
                    if (state) {
                        if (cJSON_IsBool(state)) {
                            s_motor_enabled = cJSON_IsTrue(state);
                        } else if (cJSON_IsString(state)) {
                            s_motor_enabled = (strcasecmp(state->valuestring, "ON") == 0 || strcasecmp(state->valuestring, "true") == 0 || strcmp(state->valuestring, "1") == 0);
                        } else if (cJSON_IsNumber(state)) {
                            s_motor_enabled = (state->valueint != 0);
                        }
                    }
                    cJSON_Delete(json);
                } else {
                    if (json != NULL) cJSON_Delete(json);
                    s_motor_enabled = (strcasecmp(buf, "ON") == 0 || strcasecmp(buf, "true") == 0 || strcmp(buf, "1") == 0);
                }
                ESP_LOGI(TAG, "Motor %s", s_motor_enabled ? "ENABLED" : "DISABLED");
                if (!s_motor_enabled) {
                    motor_stop();
                }
            }
            break;
        default:
            break;
    }
}

static void mqtt_app_start(void)
{
    esp_mqtt_client_config_t mqtt_cfg = {
        .broker.address.uri = MQTT_BROKER_URI,
    };
    mqtt_client = esp_mqtt_client_init(&mqtt_cfg);
    esp_mqtt_client_register_event(mqtt_client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_mqtt_client_start(mqtt_client);
}

/* ===================================================================
 * WiFi STATION MODE INITIALIZATION
 * =================================================================== */

static EventGroupHandle_t s_wifi_event_group;
#define WIFI_CONNECTED_BIT  BIT0
#define WIFI_FAIL_BIT       BIT1

static int s_retry_num = 0;

/**
 * @brief WiFi event handler for Station mode
 *
 * Handles STA start, disconnect (with retry), and IP acquisition.
 */
static void wifi_event_handler(void *arg, esp_event_base_t event_base,
                               int32_t event_id, void *event_data)
{
    (void)arg;

    if ((event_base == WIFI_EVENT) && (event_id == WIFI_EVENT_STA_START)) {
        vTaskDelay(pdMS_TO_TICKS(2000)); /* Let PHY calibration finish */
        esp_wifi_connect();
    } else if ((event_base == WIFI_EVENT) && (event_id == WIFI_EVENT_STA_DISCONNECTED)) {
        if (s_retry_num < (int)WIFI_MAX_RETRY) {
            /* Exponential backoff: 1s, 2s, 4s, 8s... capped at 10s */
            uint32_t backoff_ms = (1U << s_retry_num) * 1000U;
            if (backoff_ms > 10000U) backoff_ms = 10000U;
            vTaskDelay(pdMS_TO_TICKS(backoff_ms));
            esp_wifi_connect();
            s_retry_num++;
            ESP_LOGW(TAG, "Retrying WiFi connection... (%d/%d, backoff %ums)", s_retry_num, (int)WIFI_MAX_RETRY, (unsigned)backoff_ms);
        } else {
            xEventGroupSetBits(s_wifi_event_group, WIFI_FAIL_BIT);
            ESP_LOGE(TAG, "WiFi connection failed after %d retries", (int)WIFI_MAX_RETRY);
        }
    } else if ((event_base == IP_EVENT) && (event_id == IP_EVENT_STA_GOT_IP)) {
        ip_event_got_ip_t *event = (ip_event_got_ip_t *)event_data;
        ESP_LOGI(TAG, "Got IP: " IPSTR, IP2STR(&event->ip_info.ip));
        s_retry_num = 0;
        xEventGroupSetBits(s_wifi_event_group, WIFI_CONNECTED_BIT);
    }
}

/**
 * @brief Initialize WiFi in Station mode
 *
 * Connects to the configured WiFi router.
 * Blocks until connected or max retries exhausted.
 */
static void wifi_init_sta(void)
{
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());

    (void)esp_netif_create_default_wifi_sta();

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    ESP_ERROR_CHECK(esp_event_handler_instance_register(WIFI_EVENT, ESP_EVENT_ANY_ID,
                                                        &wifi_event_handler, NULL, NULL));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(IP_EVENT, IP_EVENT_STA_GOT_IP,
                                                        &wifi_event_handler, NULL, NULL));

    wifi_config_t sta_config = {
        .sta = {
            .ssid = WIFI_SSID,
            .password = WIFI_PASS,
            .threshold.authmode = WIFI_AUTH_WPA2_PSK,
        },
    };

    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &sta_config));
    ESP_ERROR_CHECK(esp_wifi_start());

    ESP_LOGI(TAG, "WiFi STA init done. Connecting to SSID: %s", WIFI_SSID);

    /* Block until connected or failed */
    EventBits_t bits = xEventGroupWaitBits(s_wifi_event_group,
                                           WIFI_CONNECTED_BIT | WIFI_FAIL_BIT,
                                           pdFALSE, pdFALSE, portMAX_DELAY);

    if (bits & WIFI_CONNECTED_BIT) {
        ESP_LOGI(TAG, "Connected to WiFi SSID: %s", WIFI_SSID);
    } else {
        ESP_LOGE(TAG, "Failed to connect to WiFi SSID: %s", WIFI_SSID);
    }
}


// ===================================================================
// NEW SENSOR AND CONTROL TASKS
// ===================================================================

static void heater_set_state(bool on)
{
    uint32_t gpio_num = HEATER_RELAY_GPIO;
    int active = (HEATER_ACTIVE_LEVEL != 0U) ? 1 : 0;
    int level = on ? active : (1 - active);

    if ((HEATER_OPEN_DRAIN == 1U) && (HEATER_ACTIVE_LEVEL == 0U)) {
        if (on) {
            (void)gpio_set_direction((gpio_num_t)gpio_num, GPIO_MODE_OUTPUT);
            (void)gpio_set_level((gpio_num_t)gpio_num, 0);
        } else {
            (void)gpio_set_direction((gpio_num_t)gpio_num, GPIO_MODE_INPUT);
        }
    } else {
        (void)gpio_set_direction((gpio_num_t)gpio_num, GPIO_MODE_OUTPUT);
        (void)gpio_set_level((gpio_num_t)gpio_num, level);
    }
    s_heater_state = on;
}

static void heater_control_task(void *pvParameter)
{
    /* Initialize heater relay GPIO */
    gpio_reset_pin((gpio_num_t)HEATER_RELAY_GPIO);
    heater_set_state(false); /* Start OFF with open-drain handling */
    
    const uint32_t tick_ms = 1000;  /* 1-second polling rate */
    const float hysteresis = 0.5f;  /* 0.5 degree hysteresis */
    
    while(1) {
        /* Safety: if heater disabled, NO valid temp reading yet, OR WiFi disconnected, keep relay OFF */
        if (!s_heater_enabled || !s_temp_valid || !(xEventGroupGetBits(s_wifi_event_group) & WIFI_CONNECTED_BIT)) {
            if (s_heater_state) {
                heater_set_state(false);
                ESP_LOGI(TAG, "HEATER: OFF (disabled/no-temp/no-wifi)");
            }
            s_heater_duty = 0.0f;
            
            if (!(xEventGroupGetBits(s_wifi_event_group) & WIFI_CONNECTED_BIT)) {
                xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);
            } else {
                vTaskDelay(pdMS_TO_TICKS(tick_ms));
            }
            continue;
        }
        
        /* Bang-bang control with hysteresis */
        if (s_heater_state) {
            /* Heater is currently ON, turn OFF if we reached or exceeded setpoint */
            if (s_current_temp >= s_heater_setpoint) {
                heater_set_state(false);
                s_heater_duty = 0.0f;
                ESP_LOGI(TAG, "HEATER: OFF (temp=%.2f >= setpoint=%.2f)", s_current_temp, s_heater_setpoint);
            }
        } else {
            /* Heater is currently OFF, turn ON if temperature drops below setpoint - hysteresis */
            if (s_current_temp <= (s_heater_setpoint - hysteresis)) {
                heater_set_state(true);
                s_heater_duty = 100.0f;
                ESP_LOGI(TAG, "HEATER: ON  (temp=%.2f <= %.2f)", s_current_temp, s_heater_setpoint - hysteresis);
            }
        }
        
        vTaskDelay(pdMS_TO_TICKS(tick_ms));
    }
}

static void ds18b20_task(void *pvParameter)
{
    const gpio_num_t pin = (gpio_num_t)DS18B20_GPIO;

    /* Enable internal pull-up explicitly */
    gpio_set_pull_mode(pin, GPIO_PULLUP_ONLY);

    /* Scan for DS18B20 sensor infinitely until found */
    ds18x20_addr_t addr = 0;
    size_t sensor_count = 0;

    while (sensor_count == 0) {
        /* WAIT for WiFi to connect before scanning (avoids 1-Wire timing corruption) */
        xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);

        esp_err_t err = ds18x20_scan_devices(pin, &addr, 1, &sensor_count);
        if (err == ESP_OK && sensor_count > 0) {
            ESP_LOGI(TAG, "DS18B20: Found sensor 0x%llX on GPIO%d", (unsigned long long)addr, DS18B20_GPIO);
            break;
        }
        ESP_LOGW(TAG, "DS18B20: No sensor found, retrying in 5s...");
        vTaskDelay(pdMS_TO_TICKS(5000));
    }

    int error_count = 0;

    while (1) {
        /* Block if WiFi is not connected */
        if (!(xEventGroupGetBits(s_wifi_event_group) & WIFI_CONNECTED_BIT)) {
            xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);
            continue;
        }

        float temp = 0.0f;
        esp_err_t err = ds18x20_measure_and_read(pin, addr, &temp);
        if (err == ESP_OK) {
            error_count = 0;
            s_current_temp = temp;
            s_temp_valid = true; /* Heater control can now safely use temperature */
            ESP_LOGI(TAG, "DS18B20: %.2f°C", temp);
            if (mqtt_client) {
                char buf[128];
                snprintf(buf, sizeof(buf), 
                    "{\"temperature\":%.2f,\"setpoint\":%.2f,\"duty_cycle\":%.1f,\"heater_on\":%s,\"heater_enabled\":%s}", 
                    temp, s_heater_setpoint, s_heater_duty,
                    s_heater_state ? "true" : "false",
                    s_heater_enabled ? "true" : "false");
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/temperature", buf, 0, 0, 0);
            }
        } else {
            error_count++;
            ESP_LOGW(TAG, "DS18B20: read failed (%d consecutive)", error_count);
            if (error_count > 10) {
                ESP_LOGE(TAG, "DS18B20: Too many errors, backing off 10s");
                vTaskDelay(pdMS_TO_TICKS(10000));
                error_count = 0;
            }
        }
        vTaskDelay(pdMS_TO_TICKS(2000)); /* Read every 2 seconds */
    }
}

/**
 * @brief pH sensor task — updated sampling with aggressive trim + large moving average + deadband
 *
 * Calibration:
 *  1. Place the probe in water (or a pH 7.0 buffer).
 *  2. Read the "Inst Volts" value from the serial log once it stabilises.
 *  3. Set PH_NEUTRAL_VOLTAGE_MV to that value.
 *  4. (Optional) Place probe in pH 4.0 buffer, read voltage, and compute:
 *       Slope = (PH_NEUTRAL_VOLTAGE_MV − V_pH4) / (7.0 − 4.0)
 *  5. Update PH_SLOPE accordingly.
 */
static void ph_sensor_task(void *pvParameter)
{
    ESP_LOGI(TAG, "Initializing pH Sensor on ADC1_CH6 (GPIO34)");

    /* Configure ADC channel with 12dB attenuation (matches standalone code) */
    adc_oneshot_chan_cfg_t config = {
        .bitwidth = ADC_BITWIDTH_12,
        .atten = PH_ADC_ATTEN,
    };
    ESP_ERROR_CHECK(adc_oneshot_config_channel(s_adc1_handle, (adc_channel_t)PH_ADC_CHANNEL, &config));

    /* ADC Calibration Init */
    adc_cali_handle_t cali_handle = NULL;
    bool do_calibration = false;
    adc_cali_line_fitting_config_t cali_config = {
        .unit_id = ADC_UNIT_1,
        .atten = PH_ADC_ATTEN,
        .bitwidth = ADC_BITWIDTH_12,
    };

    esp_err_t ret = adc_cali_create_scheme_line_fitting(&cali_config, &cali_handle);
    if (ret == ESP_OK) {
        do_calibration = true;
        ESP_LOGI(TAG, "pH ADC Calibration scheme created");
    } else {
        ESP_LOGW(TAG, "pH Calibration scheme creation failed, raw values will be used. Error: %s", esp_err_to_name(ret));
    }

    while (1) {
        /* Block if WiFi is not connected */
        if (!(xEventGroupGetBits(s_wifi_event_group) & WIFI_CONNECTED_BIT)) {
            xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);
            continue;
        }

        int sample_buffer[PH_SAMPLES_PER_READ];

        /* 1. Collect PH_SAMPLES_PER_READ rapid samples (5 ms apart → ~150 ms total) */
        for (int i = 0; i < PH_SAMPLES_PER_READ; i++) {
            ESP_ERROR_CHECK(adc_oneshot_read(s_adc1_handle, (adc_channel_t)PH_ADC_CHANNEL, &sample_buffer[i]));
            vTaskDelay(pdMS_TO_TICKS(5));
        }

        /* 2. Sort (bubble sort — fine for 30 elements on ESP32) */
        for (int i = 0; i < PH_SAMPLES_PER_READ - 1; i++) {
            for (int j = 0; j < PH_SAMPLES_PER_READ - 1 - i; j++) {
                if (sample_buffer[j] > sample_buffer[j + 1]) {
                    int temp = sample_buffer[j];
                    sample_buffer[j] = sample_buffer[j + 1];
                    sample_buffer[j + 1] = temp;
                }
            }
        }

        /* 3. Trimmed mean: discard PH_TRIM_COUNT lowest and highest, average the rest */
        int keep = PH_SAMPLES_PER_READ - 2 * PH_TRIM_COUNT;  /* 30 - 20 = 10 */
        long adc_raw_sum = 0;
        for (int i = PH_TRIM_COUNT; i < PH_TRIM_COUNT + keep; i++) {
            adc_raw_sum += sample_buffer[i];
        }
        int adc_raw = adc_raw_sum / keep;

        /* 4. Convert raw ADC to calibrated millivolts */
        int voltage_mv = 0;
        if (do_calibration) {
            ESP_ERROR_CHECK(adc_cali_raw_to_voltage(cali_handle, adc_raw, &voltage_mv));
        } else {
            voltage_mv = (adc_raw * 3300) / 4095;
        }

        /* 5. Push into 100-sample moving-average ring buffer */
        s_ph_voltage_buffer[s_ph_buf_idx] = voltage_mv;
        s_ph_buf_idx = (s_ph_buf_idx + 1) % PH_FILTER_SIZE;
        if (s_ph_buf_count < PH_FILTER_SIZE) s_ph_buf_count++;

        /* 6. Compute moving average */
        long sum = 0;
        for (int i = 0; i < s_ph_buf_count; i++) {
            sum += s_ph_voltage_buffer[i];
        }
        uint32_t avg_voltage = (uint32_t)(sum / s_ph_buf_count);

        /* 7. Convert to pH: pH = 7.0 + (V_neutral − V_read) / Slope */
        float ph_raw = 7.0f + ((PH_NEUTRAL_VOLTAGE_MV - (float)avg_voltage) / PH_SLOPE);

        /* 8. Deadband: only update displayed value if change exceeds threshold */
        if (s_ph_first_reading || fabsf(ph_raw - s_ph_displayed) >= PH_DEADBAND) {
            s_ph_displayed = ph_raw;
            s_ph_first_reading = false;
        }

        /* 9. Round to 1 decimal place for a rock-steady display */
        float ph_display = roundf(s_ph_displayed * 10.0f) / 10.0f;
        s_current_ph = ph_display;

        ESP_LOGI(TAG, "pH: Raw ADC: %4d | Inst Volts: %4d mV | Avg Volts: %4lu mV | pH: %4.1f",
                 adc_raw, voltage_mv, (unsigned long)avg_voltage, ph_display);

        /* Sensor-connected guard */
        const float PH_VOLTAGE_MIN_MV = 100.0f;
        const float PH_VOLTAGE_MAX_MV = 3250.0f;
        s_ph_connected = (avg_voltage >= (uint32_t)PH_VOLTAGE_MIN_MV && avg_voltage <= (uint32_t)PH_VOLTAGE_MAX_MV);

        if (s_ph_connected) {
            if (mqtt_client) {
                char buf[128];
                snprintf(buf, sizeof(buf),
                    "{\"ph_value\":%.1f,\"raw_mv\":%lu,\"avg_mv\":%lu,\"connected\":true}",
                    ph_display, (unsigned long)voltage_mv, (unsigned long)avg_voltage);
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/ph", buf, 0, 0, 0);
            }
        } else {
            ESP_LOGW(TAG, "pH sensor not detected (voltage=%lu mV — outside valid range)", (unsigned long)avg_voltage);
            if (mqtt_client) {
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/ph",
                    "{\"ph_value\":null,\"raw_mv\":null,\"avg_mv\":null,\"connected\":false}", 0, 0, 0);
            }
        }

        /* Wait remaining time to keep ~500 ms total cycle
         * (30 × 5 ms = 150 ms sampling → 350 ms wait) */
        vTaskDelay(pdMS_TO_TICKS(350));
    }
}

// ===================================================================
// STARTUP AND INITIALIZATION TASKS
// ===================================================================

static void wifi_task(void *pvParameter)
{
    ESP_LOGI(TAG, "wifi_task: connecting to WiFi...");
    wifi_init_sta();
    ESP_LOGI(TAG, "wifi_task: WiFi connected, starting MQTT");
    mqtt_app_start();
    vTaskDelete(NULL);
}

static void pumps_task(void *pvParameter)
{
    ESP_LOGI(TAG, "pumps_task: initializing pumps");
    init_pumps();
    /* Log stack high water mark to help tune task stack sizes */
    UBaseType_t hwm = uxTaskGetStackHighWaterMark(NULL);
    ESP_LOGI(TAG, "pumps_task: pumps ready (stack high water mark: %u words)", (unsigned)hwm);
    vTaskDelete(NULL);
}

static void startup_task(void *pvParameter)
{
    ESP_LOGI(TAG, "startup_task: begin");

    s_wifi_event_group = xEventGroupCreate();

    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    /* Initialize shared ADC Unit 1 centrally to prevent race conditions */
    if (s_adc1_handle == NULL) {
        adc_oneshot_unit_init_cfg_t init_config1 = {
            .unit_id = ADC_UNIT_1,
            .ulp_mode = ADC_ULP_MODE_DISABLE,
        };
        ESP_ERROR_CHECK(adc_oneshot_new_unit(&init_config1, &s_adc1_handle));
    }

    /* Create smaller init tasks */
    BaseType_t r;

    r = xTaskCreatePinnedToCore(wifi_task, "wifi", 4096, NULL, 5, NULL, tskNO_AFFINITY);
    if (r != pdPASS) ESP_LOGW(TAG, "Failed to create wifi_task");

    r = xTaskCreatePinnedToCore(pumps_task, "pumps", 4096, NULL, 5, NULL, tskNO_AFFINITY);
    if (r != pdPASS) ESP_LOGW(TAG, "Failed to create pumps_task");

    r = xTaskCreatePinnedToCore(us_sensor_task, "us_sensor", 4096, NULL, 7, NULL, tskNO_AFFINITY);
    if (r != pdPASS) ESP_LOGW(TAG, "Failed to create us_sensor task");

    xTaskCreatePinnedToCore(flow_task, "flow", 4096, NULL, 5, NULL, tskNO_AFFINITY);
    
    xTaskCreatePinnedToCore(heater_control_task, "heater", 4096, NULL, 5, NULL, tskNO_AFFINITY);
    xTaskCreatePinnedToCore(ph_sensor_task, "ph", 4096, NULL, 5, NULL, tskNO_AFFINITY);
    xTaskCreatePinnedToCore(ds18b20_task, "ds18b20", 4096, NULL, 5, NULL, tskNO_AFFINITY);

    /* Stirrer motor: init hardware then launch control task */
    motor_init();
    xTaskCreatePinnedToCore(motor_task, "motor", 4096, NULL, 6, NULL, tskNO_AFFINITY);

    ESP_LOGI(TAG, "startup_task: all init tasks created, deleting self");
    vTaskDelete(NULL);
}

// ------------------------ APP MAIN ------------------------
void app_main(void)
{
    flow_init();
    BaseType_t r = xTaskCreatePinnedToCore(startup_task, "startup", 8192, NULL, 5, NULL, tskNO_AFFINITY);
    if (r != pdPASS) {
        ESP_LOGE(TAG, "Failed to create startup task");
    }
}

static const char *US_TAG = "ULTRASONIC_APP";
static void us_sensor_task(void *pvParameter)
{
    ultrasonic_sensor_t sensor = {
        .trigger_pin = GPIO_NUM_33, // change to your TRIG pin
        .echo_pin = GPIO_NUM_32     // change to your ECHO pin
    };

    esp_err_t rc = ultrasonic_init(&sensor);
    if (rc != ESP_OK) {
        ESP_LOGE(US_TAG, "ultrasonic_init failed: %s", esp_err_to_name(rc));
        vTaskDelete(NULL);
        return;
    }
    float litre = 0.0f;
    while (1) {
        /* Suspend behavior when WiFi drops, ensure pumps turn off for safety */
        if (!(xEventGroupGetBits(s_wifi_event_group) & WIFI_CONNECTED_BIT)) {
            (void)pump_set_state(1, false);
            (void)pump_set_state(2, false);
            xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);
            continue;
        }

        uint32_t distance_cm = s_ultrasonic_distance_cm; /* start from last good value */
        bool measured = false;

        /* Retry up to 3 times — timing-sensitive, preemption can corrupt reads */
        for (int try = 0; try < 3 && !measured; try++) {
            rc = ultrasonic_measure_cm(&sensor, US_MEASURE_MAX_CM, &distance_cm);
            if (rc == ESP_OK) {
                measured = true;
            } else {
                vTaskDelay(pdMS_TO_TICKS(100)); /* brief settle before retry */
            }
        }

        if (measured) {
            s_ultrasonic_distance_cm = distance_cm;
            ESP_LOGI(US_TAG, "Distance: %" PRIu32 " cm", distance_cm);
            /* Calculate water volume: (tank_height - distance) * surface_area / 1000 */
            float h = US_TANK_HEIGHT_CM - (float)distance_cm;
            if (h < 0.0f) { h = 0.0f; }
            litre = (h * US_TANK_SURFACE_AREA) / 1000.0f;
            /* clamp to physical capacity */
            float max_l = (US_TANK_HEIGHT_CM * US_TANK_SURFACE_AREA) / 1000.0f;
            if (litre > max_l) { litre = max_l; }
            s_ultrasonic_litre = litre;
            ESP_LOGI(US_TAG, "Litres: %.2f", litre);
            if (mqtt_client) {
                char buf[64];
                snprintf(buf, sizeof(buf), "{\"distance_cm\":%" PRIu32 ",\"litres\":%.2f}", distance_cm, litre);
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/level", buf, 0, 0, 0);
            }
        } else {
            /* All 3 retries failed — keep previous reading */
            ESP_LOGW(US_TAG, "ultrasonic_measure_cm: 3 retries failed");
        }

        /* ============================================================
         * SAFETY WATCHDOG (Ultrasonic)
         * ============================================================ */
        bool pump1_on = pump_get_state(1);
        bool pump2_on = pump_get_state(2);

        /* --- Hard overflow safety (always active regardless of dosing state) --- */
        bool distance_at_threshold = ((float)s_ultrasonic_distance_cm <= US_MAX_DISTANCE_CM);
        bool volume_at_threshold   = (litre >= US_MAX_LITERS);
        if ((distance_at_threshold || volume_at_threshold) && (pump1_on || pump2_on)) {
            ESP_LOGW(US_TAG, "OVERFLOW SAFETY: dist=%u cm, vol=%.2f L. Emergency stop!",
                     (unsigned)s_ultrasonic_distance_cm, litre);
            (void)pump_set_state(1, false);
            (void)pump_set_state(2, false);
            s_pump1_dosing = false;
            s_pump2_dosing = false;
        }

        /* ============================================================
         * HIGH-SPEED HYBRID DOSING OVERRIDE (Ultrasonic)
         * ============================================================ */
        if (s_pump1_dosing) {
            float disp = litre - s_pump1_start_volume;
            if (disp < 0.0f) disp = 0.0f;
            s_pump1_dispensed = disp; /* Override flow sensor's dispensed value for perfectly accurate UI */
            
            if (disp >= s_pump1_target_liters) {
                pump_set_state(1, false);
                s_pump1_dosing = false;
                ESP_LOGI(US_TAG, "Pump1 DONE (Ultrasonic Override): target %.2f L, disp %.2f L", s_pump1_target_liters, disp);
                if (mqtt_client) {
                    char dbuf[128];
                    snprintf(dbuf, sizeof(dbuf), "{\"state\":\"done\",\"pump\":1,\"target\":%.2f,\"dispensed\":%.2f}", s_pump1_target_liters, disp);
                    esp_mqtt_client_publish(mqtt_client, "mixer/status/pump1", dbuf, 0, 1, 0);
                }
                s_pump1_target_liters = 0.0f;
            }
        }

        if (s_pump2_dosing) {
            float disp = litre - s_pump2_start_volume;
            if (disp < 0.0f) disp = 0.0f;
            s_pump2_dispensed = disp;
            
            if (disp >= s_pump2_target_liters) {
                pump_set_state(2, false);
                s_pump2_dosing = false;
                ESP_LOGI(US_TAG, "Pump2 DONE (Ultrasonic Override): target %.2f L, disp %.2f L", s_pump2_target_liters, disp);
                if (mqtt_client) {
                    char dbuf[128];
                    snprintf(dbuf, sizeof(dbuf), "{\"state\":\"done\",\"pump\":2,\"target\":%.2f,\"dispensed\":%.2f}", s_pump2_target_liters, disp);
                    esp_mqtt_client_publish(mqtt_client, "mixer/status/pump2", dbuf, 0, 1, 0);
                }
                s_pump2_target_liters = 0.0f;
            }
        }

        /* Adaptive sampling: 50ms during dosing, 500ms otherwise */
        uint32_t delay_ms = (s_pump1_dosing || s_pump2_dosing) ? US_DOSING_INTERVAL_MS : US_MEASURE_INTERVAL_MS;
        vTaskDelay(pdMS_TO_TICKS(delay_ms));
    }
    
}

static const char *FM_TAG = "FLOW";

/* ISR: increment atomic pulse counter for Tank 1 (IRAM_ATTR for ISR reliability) */
static void IRAM_ATTR flow_pulse_isr(void *arg)
{
    (void)arg;
    (void)atomic_fetch_add_explicit(&s_pulse_count, 1U, memory_order_relaxed);
}

/* ISR: increment atomic pulse counter for Tank 2 */
static void IRAM_ATTR flow_pulse2_isr(void *arg)
{
    (void)arg;
    (void)atomic_fetch_add_explicit(&s_pulse_count2, 1U, memory_order_relaxed);
}

/* Measurement task: compute L/min and handle precise volumetric dosing */
void flow_task(void *pvParameter)
{
    const TickType_t tick_ms = 50; /* 50ms fast loop for precision dosing */
    const TickType_t report_interval_ms = 2000;
    uint32_t time_elapsed = 0;
    
    /* Accumulators for 2-second flow rate calculations */
    uint32_t acc_p1 = 0;
    uint32_t acc_p2 = 0;

    while (1) {
        /* Suspend behavior when WiFi drops, ensure pumps turn off for safety */
        if (!(xEventGroupGetBits(s_wifi_event_group) & WIFI_CONNECTED_BIT)) {
            (void)pump_set_state(1, false);
            (void)pump_set_state(2, false);
            s_pump1_dosing = false;
            s_pump2_dosing = false;
            xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);
            continue;
        }

        vTaskDelay(pdMS_TO_TICKS(tick_ms));
        time_elapsed += tick_ms;

        /* Check pump states BEFORE processing pulses */
        bool p1_on = pump_get_state(1);
        bool p2_on = pump_get_state(2);

        /* Get pulses that occurred in the last 50ms */
        uint32_t p1_chunk = atomic_exchange_explicit(&s_pulse_count, 0u, memory_order_acq_rel);
        uint32_t p2_chunk = atomic_exchange_explicit(&s_pulse_count2, 0u, memory_order_acq_rel);

        /* Discard pulses when pump is OFF — they are EMI noise from the other pump */
        uint32_t p1 = p1_on ? p1_chunk : 0u;
        uint32_t p2 = p2_on ? p2_chunk : 0u;

        acc_p1 += p1;
        acc_p2 += p2;

        /* ============================================================
         * FLOW RATE MONITORING (UI Only, Shutdown managed by Ultrasonic)
         * ============================================================ */
        
        /* --- Pump 1 tracking --- */
        if (s_pump1_dosing && p1_on) {
            float added_liters = (float)p1 / PULSES_PER_LITER;
            s_cumulative_liters += added_liters;
        } else if (s_pump1_dosing && !p1_on) {
            s_pump1_dosing = false; /* Catch external manual shutoffs */
        }

        /* --- Pump 2 tracking --- */
        if (s_pump2_dosing && p2_on) {
            float added_liters = (float)p2 / PULSES_PER_LITER;
            s_cumulative_liters += added_liters;
        } else if (s_pump2_dosing && !p2_on) {
            s_pump2_dosing = false;
        }

        /* ============================================================
         * 2-SECOND REPORTING
         * ============================================================ */
        if (time_elapsed >= report_interval_ms) {
            const float seconds = report_interval_ms / 1000.0f;
            
            float l1  = (float)acc_p1 / PULSES_PER_LITER;
            float lpm1 = (l1 * 60.0f) / seconds;
            s_flow_state.last_pulses = acc_p1;
            s_flow_state.last_liters = l1;
            s_flow_state.last_lpm    = lpm1;

            float l2  = (float)acc_p2 / PULSES_PER_LITER;
            float lpm2 = (l2 * 60.0f) / seconds;
            s_flow_state2.last_pulses = acc_p2;
            s_flow_state2.last_liters = l2;
            s_flow_state2.last_lpm    = lpm2;
            
            ESP_LOGI(FM_TAG,
                "T1: p=%" PRIu32 " lpm=%.3f disp=%.3f | T2: p=%" PRIu32 " lpm=%.3f disp=%.3f | cum=%.3f",
                acc_p1, lpm1, s_pump1_dispensed, acc_p2, lpm2, s_pump2_dispensed, s_cumulative_liters);

            if (mqtt_client) {
                char buf[128];
                snprintf(buf, sizeof(buf),
                    "{\"flow_lpm\":%.3f,\"dispensed\":%.3f,\"pulses\":%" PRIu32 "}",
                    lpm1, s_pump1_dispensed, acc_p1);
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/flow/tank1", buf, 0, 0, 0);

                snprintf(buf, sizeof(buf),
                    "{\"flow_lpm\":%.3f,\"dispensed\":%.3f,\"pulses\":%" PRIu32 "}",
                    lpm2, s_pump2_dispensed, acc_p2);
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/flow/tank2", buf, 0, 0, 0);

                snprintf(buf, sizeof(buf),
                    "{\"flow_lpm\":%.3f,\"cumulative\":%.4f"
                    ",\"pump1_dispensed\":%.3f,\"pump2_dispensed\":%.3f}",
                    lpm1 + lpm2, s_cumulative_liters,
                    s_pump1_dispensed, s_pump2_dispensed);
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/flow", buf, 0, 0, 0);
            }
            
            /* Reset accumulators for next interval */
            time_elapsed = 0;
            acc_p1 = 0;
            acc_p2 = 0;
        }
    }
}

/* Accessor: get latest flow values. Because we reset the counter in the task, callers
   should call this after the first measurement interval has elapsed to get meaningful data. */
/**
 * @brief Get latest flow sensor values
 * 
 * Retrieves the most recent snapshot of flow measurements.
 * Values are updated by the flow measurement task.
 * 
 * @param out_lpm Pointer to store flow rate in liters per minute
 * @param out_pulses Pointer to store pulse count in last interval
 * @param out_liters Pointer to store liters in last interval
 */
void flow_get_latest(float *out_lpm, uint32_t *out_pulses, float *out_liters)
{
    if (out_pulses != NULL) {
        *out_pulses = s_flow_state.last_pulses;
    }
    if (out_liters != NULL) {
        *out_liters = s_flow_state.last_liters;
    }
    if (out_lpm != NULL) {
        *out_lpm = s_flow_state.last_lpm;
    }
}

/* ===================================================================
 * STIRRER MOTOR CONTROL IMPLEMENTATION
 * ===================================================================
 * 12V brushed DC motor with 11 PPR encoder, driven via L298N H-bridge.
 * Closed-loop PI speed control with:
 *   - LEDC PWM for speed (ENA pin)
 *   - GPIO direction control (IN1/IN2)
 *   - ISR-based encoder pulse counting on GPIO 34
 *   - Rate-limited soft start/stop (ramp-up / ramp-down)
 *   - Stall detection (no encoder pulses while duty > threshold)
 *   - MQTT telemetry publishing
 * =================================================================== */

static const char *MTR_TAG = "MOTOR";

/**
 * @brief Initialize LEDC PWM, direction GPIOs, and ADC for Tachogenerator.
 */
static void motor_init(void)
{
    /* --- Direction GPIOs (IN1, IN2) --- */
    gpio_config_t dir_conf = {
        .pin_bit_mask = (1ULL << MOTOR_IN1_GPIO) | (1ULL << MOTOR_IN2_GPIO),
        .mode         = GPIO_MODE_OUTPUT,
        .pull_up_en   = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type    = GPIO_INTR_DISABLE,
    };
    ESP_ERROR_CHECK(gpio_config(&dir_conf));
    gpio_set_level((gpio_num_t)MOTOR_IN1_GPIO, 0);
    gpio_set_level((gpio_num_t)MOTOR_IN2_GPIO, 0);

    /* --- LEDC PWM (ENA pin) --- */
    ledc_timer_config_t timer_cfg = {
        .speed_mode      = LEDC_LOW_SPEED_MODE,
        .timer_num       = LEDC_TIMER_1,       /* Timer 1 (Timer 0 may be used elsewhere) */
        .duty_resolution = MOTOR_PWM_BITS,      /* 10-bit: 0..1023 */
        .freq_hz         = MOTOR_PWM_FREQ,      /* 500 Hz */
        .clk_cfg         = LEDC_AUTO_CLK,
    };
    ESP_ERROR_CHECK(ledc_timer_config(&timer_cfg));

    ledc_channel_config_t ch_cfg = {
        .speed_mode = LEDC_LOW_SPEED_MODE,
        .channel    = LEDC_CHANNEL_1,           /* Channel 1 */
        .timer_sel  = LEDC_TIMER_1,
        .intr_type  = LEDC_INTR_DISABLE,
        .gpio_num   = MOTOR_ENA_GPIO,
        .duty       = 0,
        .hpoint     = 0,
    };
    ESP_ERROR_CHECK(ledc_channel_config(&ch_cfg));

    /* --- ADC for Tachogenerator --- */
    adc_oneshot_chan_cfg_t config = {
        .bitwidth = ADC_BITWIDTH_12,
        .atten = ADC_ATTEN_DB_11,
    };
    ESP_ERROR_CHECK(adc_oneshot_config_channel(s_adc1_handle, (adc_channel_t)MOTOR_TACHO_ADC_CHANNEL, &config));

    /* Reset state */
    s_motor_filtered_rpm = 0.0f;
    s_motor_current_duty = 0;
    s_motor_prev_count   = 0;
    s_motor_stalled      = false;
    s_motor_pi_integral  = 0.0f;
    s_motor_pi_prev_out  = 0.0f;

    ESP_LOGI(MTR_TAG, "Motor initialized (IN1=%u IN2=%u ENA=%u ADC_CH=%u, %u Hz PWM)",
             (unsigned)MOTOR_IN1_GPIO, (unsigned)MOTOR_IN2_GPIO,
             (unsigned)MOTOR_ENA_GPIO, (unsigned)MOTOR_TACHO_ADC_CHANNEL,
             (unsigned)MOTOR_PWM_FREQ);
}

/**
 * @brief Set PWM duty cycle with hardware clamp.
 */
static void motor_set_pwm(int duty)
{
    if (duty < 0) duty = 0;
    if (duty > (int)MOTOR_PWM_MAX) duty = (int)MOTOR_PWM_MAX;
    ledc_set_duty(LEDC_LOW_SPEED_MODE, LEDC_CHANNEL_1, (uint32_t)duty);
    ledc_update_duty(LEDC_LOW_SPEED_MODE, LEDC_CHANNEL_1);
    s_motor_current_duty = duty;
}

/**
 * @brief Set motor direction. Forward = IN1 HIGH, IN2 LOW.
 */
static void motor_set_direction(bool forward)
{
    if (forward) {
        gpio_set_level((gpio_num_t)MOTOR_IN1_GPIO, 1);
        gpio_set_level((gpio_num_t)MOTOR_IN2_GPIO, 0);
    } else {
        gpio_set_level((gpio_num_t)MOTOR_IN1_GPIO, 0);
        gpio_set_level((gpio_num_t)MOTOR_IN2_GPIO, 1);
    }
}

/**
 * @brief Brake: both IN pins HIGH shorts motor terminals for fast stop.
 */
static void motor_brake(void)
{
    gpio_set_level((gpio_num_t)MOTOR_IN1_GPIO, 1);
    gpio_set_level((gpio_num_t)MOTOR_IN2_GPIO, 1);
    motor_set_pwm((int)MOTOR_PWM_MAX); /* Full brake torque */
}

/**
 * @brief Emergency stop: zero PWM, coast, reset PI.
 */
static void motor_stop(void)
{
    motor_set_pwm(0);
    gpio_set_level((gpio_num_t)MOTOR_IN1_GPIO, 0);
    gpio_set_level((gpio_num_t)MOTOR_IN2_GPIO, 0);
    s_motor_filtered_rpm = 0.0f;
    s_motor_pi_integral  = 0.0f;
    s_motor_pi_prev_out  = 0.0f;
    s_motor_current_duty = 0;
    s_motor_stalled      = false;
    ESP_LOGI(MTR_TAG, "Motor STOPPED");
}

/**
 * @brief Compute one PI cycle with conditional anti-windup.
 *
 * Uses the same mathematical structure as the heater PI but tuned for
 * fast motor dynamics (100ms loop vs 20s thermal window).
 *
 * @param setpoint  Target RPM
 * @param measured  Filtered RPM from encoder
 * @return Clamped output in range [0 .. MOTOR_PWM_MAX]
 */
static float motor_pi_compute(float setpoint, float measured)
{
    float error = setpoint - measured;
    const float dt = MOTOR_CONTROL_MS / 1000.0f; /* 0.1 s */

    /* Conditional anti-windup: don't integrate if output is saturated
     * in the same direction as the error. */
    bool sat_high = (s_motor_pi_prev_out >= (float)MOTOR_PWM_MAX) && (error > 0.0f);
    bool sat_low  = (s_motor_pi_prev_out <= 0.0f) && (error < 0.0f);

    if (!sat_high && !sat_low) {
        s_motor_pi_integral += error * dt;
        /* Clamp integral to prevent massive windup */
        if (s_motor_pi_integral > (float)MOTOR_PWM_MAX) {
            s_motor_pi_integral = (float)MOTOR_PWM_MAX;
        } else if (s_motor_pi_integral < -(float)MOTOR_PWM_MAX) {
            s_motor_pi_integral = -(float)MOTOR_PWM_MAX;
        }
    }

    float output = (MOTOR_KP * error) + (MOTOR_KI * s_motor_pi_integral);

    /* Clamp output */
    if (output > (float)MOTOR_PWM_MAX) output = (float)MOTOR_PWM_MAX;
    if (output < 0.0f) output = 0.0f;

    s_motor_pi_prev_out = output;
    return output;
}

/**
 * @brief Motor control FreeRTOS task.
 *
 * Runs at 10 Hz (MOTOR_CONTROL_MS = 100ms). Each cycle:
 *   1. Read encoder pulses (ISR-counted, atomic exchange)
 *   2. Calculate raw RPM, apply EMA low-pass filter
 *   3. Check stall condition
 *   4. Run PI controller (setpoint → duty)
 *   5. Rate-limit duty change (soft start/stop)
 *   6. Apply PWM
 *   7. Publish telemetry to MQTT
 */
static void motor_task(void *pvParameter)
{
    ESP_LOGI(MTR_TAG, "Motor control task started (period=%ums)", (unsigned)MOTOR_CONTROL_MS);

    const float dt = MOTOR_CONTROL_MS / 1000.0f;
    uint32_t stall_timer_ms = 0;
    uint32_t mqtt_pub_counter = 0;

    TickType_t last_wake = xTaskGetTickCount();

    while (1) {
        /* ---- WiFi dependency: pause motor if WiFi drops ---- */
        if (!(xEventGroupGetBits(s_wifi_event_group) & WIFI_CONNECTED_BIT)) {
            motor_stop();
            xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);
            last_wake = xTaskGetTickCount();
            continue;
        }

        /* 1. Read Tachogenerator ADC (0-4095 mapped to 0-3.3V) */
        int raw_adc = 0;
        float target_rpm = (s_motor_setpoint_pct / 100.0f) * MOTOR_MAX_RPM;
        int target_duty = 0;

        /* Only read ADC and run PI when the motor is supposed to be running.
         * When motor is OFF, pump EMI couples into the tachogenerator ADC pin
         * and produces phantom RPM readings (up to ~20 RPM). */
        if (s_motor_enabled && s_motor_setpoint_pct > 0.0f) {
            esp_err_t err = adc_oneshot_read(s_adc1_handle, (adc_channel_t)MOTOR_TACHO_ADC_CHANNEL, &raw_adc);
            if (err != ESP_OK) raw_adc = 0;

            /* 2. Calculate raw RPM (Assuming 3.3V = MOTOR_MAX_RPM, linear scaling) */
            float raw_rpm = ((float)raw_adc / 4095.0f) * MOTOR_MAX_RPM;

            /* 3. Exponential moving average filter */
            s_motor_filtered_rpm = (MOTOR_RPM_ALPHA * raw_rpm) +
                                   ((1.0f - MOTOR_RPM_ALPHA) * s_motor_filtered_rpm);

            /* 4. Run PI Controller to get target duty */
            target_duty = (int)motor_pi_compute(target_rpm, s_motor_filtered_rpm);
        } else {
            /* Motor is OFF — force everything to zero, ignore ADC noise */
            s_motor_filtered_rpm = 0.0f;
            raw_adc = 0;
        }

        /* 12. Periodic logging + MQTT publish (every 500ms = every 5th cycle) */
        mqtt_pub_counter++;
        if (mqtt_pub_counter >= 5) {
            mqtt_pub_counter = 0;

            float speed_pct = (s_motor_filtered_rpm / MOTOR_MAX_RPM) * 100.0f;
            float duty_pct  = ((float)s_motor_current_duty / (float)MOTOR_PWM_MAX) * 100.0f;

            ESP_LOGI(MTR_TAG, "RPM=%.0f (target=%.0f) duty=%d (%.1f%%) set=%.1f%% adc=%d",
                     s_motor_filtered_rpm, target_rpm,
                     s_motor_current_duty, duty_pct,
                     s_motor_setpoint_pct, raw_adc);

            if (mqtt_client) {
                char buf[160];
                snprintf(buf, sizeof(buf),
                    "{\"rpm\":%.0f,\"target_rpm\":%.0f,\"speed_pct\":%.1f,"
                    "\"duty_pct\":%.1f,\"setpoint_pct\":%.1f,"
                    "\"stalled\":%s,\"enabled\":%s}",
                    s_motor_filtered_rpm, target_rpm, speed_pct,
                    duty_pct, s_motor_setpoint_pct,
                    s_motor_stalled ? "true" : "false",
                    s_motor_enabled ? "true" : "false");
                esp_mqtt_client_publish(mqtt_client, "mixer/sensors/motor", buf, 0, 0, 0);
            }
        }

        /* 5. If disabled or setpoint is zero → stop */
        if (!s_motor_enabled || s_motor_setpoint_pct <= 0.0f) {
            s_motor_filtered_rpm = 0.0f;
            s_motor_stalled = false;
            stall_timer_ms = 0;

            /* Ramp down smoothly */
            if (s_motor_current_duty > 0) {
                int new_duty = s_motor_current_duty - MOTOR_RAMP_DOWN;
                if (new_duty < 0) new_duty = 0;
                motor_set_pwm(new_duty);
                if (new_duty == 0) {
                    gpio_set_level((gpio_num_t)MOTOR_IN1_GPIO, 0);
                    gpio_set_level((gpio_num_t)MOTOR_IN2_GPIO, 0);
                }
            }

            vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(MOTOR_CONTROL_MS));
            continue;
        }

        /* 6. Set direction (mixer always forward) */
        motor_set_direction(true);

        /* 7. Rate limiting (soft start / soft stop) to reach target_duty */
        int new_duty = target_duty;
        int delta = new_duty - s_motor_current_duty;
        if (delta > MOTOR_RAMP_UP) {
            new_duty = s_motor_current_duty + MOTOR_RAMP_UP;
        } else if (delta < -MOTOR_RAMP_DOWN) {
            new_duty = s_motor_current_duty - MOTOR_RAMP_DOWN;
        }

        /* 11. Apply PWM */
        motor_set_pwm(new_duty);

        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(MOTOR_CONTROL_MS));
    }
}
