idf_component_register(
    SRCS "main.c"
    INCLUDE_DIRS "."
    REQUIRES esp_wifi mqtt esp_event nvs_flash driver esp_adc json
)
