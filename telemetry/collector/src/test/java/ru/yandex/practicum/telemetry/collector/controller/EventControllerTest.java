package ru.yandex.practicum.telemetry.collector.controller;

import org.apache.avro.specific.SpecificRecordBase;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import ru.yandex.practicum.kafka.serializer.GeneralAvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.collector.config.KafkaConfig.TopicType;
import ru.yandex.practicum.telemetry.collector.service.KafkaEventProducer;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventController.class)
@ComponentScan("ru.yandex.practicum.telemetry.collector.service.handler")
class EventControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private KafkaEventProducer producer;

    private final GeneralAvroSerializer serializer = new GeneralAvroSerializer();

    @Test
    void collectLightSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.light.3",
                  "hubId": "hub-2",
                  "timestamp": "2024-08-06T16:54:03.129Z",
                  "type": "LIGHT_SENSOR_EVENT",
                  "linkQuality": 75,
                  "luminosity": 59
                }
                """;

        mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        SensorEventAvro avro = captureSensorEvent("hub-2");
        assertThat(avro.getId()).isEqualTo("sensor.light.3");
        assertThat(avro.getPayload()).isInstanceOf(LightSensorAvro.class);
        LightSensorAvro payload = (LightSensorAvro) avro.getPayload();
        assertThat(payload.getLinkQuality()).isEqualTo(75);
        assertThat(payload.getLuminosity()).isEqualTo(59);
        assertThat(serializer.serialize("telemetry.sensors.v1", avro)).isNotEmpty();
    }

    @Test
    void collectClimateSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.climate.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T16:54:03.129Z",
                  "type": "CLIMATE_SENSOR_EVENT",
                  "temperatureC": 23,
                  "humidity": 45,
                  "co2Level": 600
                }
                """;

        mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        SensorEventAvro avro = captureSensorEvent("hub-1");
        assertThat(avro.getPayload()).isInstanceOf(ClimateSensorAvro.class);
        ClimateSensorAvro payload = (ClimateSensorAvro) avro.getPayload();
        assertThat(payload.getTemperatureC()).isEqualTo(23);
        assertThat(payload.getHumidity()).isEqualTo(45);
        assertThat(payload.getCo2Level()).isEqualTo(600);
        assertThat(serializer.serialize("telemetry.sensors.v1", avro)).isNotEmpty();
    }

    @Test
    void collectMotionSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.motion.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T16:54:03.129Z",
                  "type": "MOTION_SENSOR_EVENT",
                  "linkQuality": 80,
                  "motion": true,
                  "voltage": 3300
                }
                """;

        mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        SensorEventAvro avro = captureSensorEvent("hub-1");
        assertThat(avro.getPayload()).isInstanceOf(MotionSensorAvro.class);
        MotionSensorAvro payload = (MotionSensorAvro) avro.getPayload();
        assertThat(payload.getMotion()).isTrue();
        assertThat(payload.getVoltage()).isEqualTo(3300);
        assertThat(serializer.serialize("telemetry.sensors.v1", avro)).isNotEmpty();
    }

    @Test
    void collectSwitchSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.switch.4356",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T17:54:03.129Z",
                  "type": "SWITCH_SENSOR_EVENT",
                  "state": true
                }
                """;

        mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        SensorEventAvro avro = captureSensorEvent("hub-1");
        assertThat(avro.getPayload()).isInstanceOf(SwitchSensorAvro.class);
        assertThat(((SwitchSensorAvro) avro.getPayload()).getState()).isTrue();
        assertThat(serializer.serialize("telemetry.sensors.v1", avro)).isNotEmpty();
    }

    @Test
    void collectTemperatureSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.temp.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T17:54:03.129Z",
                  "type": "TEMPERATURE_SENSOR_EVENT",
                  "temperatureC": 20,
                  "temperatureF": 68
                }
                """;

        mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        SensorEventAvro avro = captureSensorEvent("hub-1");
        assertThat(avro.getPayload()).isInstanceOf(TemperatureSensorAvro.class);
        TemperatureSensorAvro payload = (TemperatureSensorAvro) avro.getPayload();
        assertThat(payload.getTemperatureC()).isEqualTo(20);
        assertThat(payload.getTemperatureF()).isEqualTo(68);
        assertThat(serializer.serialize("telemetry.sensors.v1", avro)).isNotEmpty();
    }

    @Test
    void collectDeviceAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub.12345",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "type": "DEVICE_ADDED",
                  "id": "sensor.light.3",
                  "deviceType": "MOTION_SENSOR"
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        HubEventAvro avro = captureHubEvent("hub.12345");
        assertThat(avro.getPayload()).isInstanceOf(DeviceAddedEventAvro.class);
        DeviceAddedEventAvro payload = (DeviceAddedEventAvro) avro.getPayload();
        assertThat(payload.getId()).isEqualTo("sensor.light.3");
        assertThat(payload.getType()).isEqualTo(DeviceTypeAvro.MOTION_SENSOR);
        assertThat(serializer.serialize("telemetry.hubs.v1", avro)).isNotEmpty();
    }

    @Test
    void collectDeviceRemovedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub.12345",
                  "type": "DEVICE_REMOVED",
                  "id": "sensor.light.3"
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        HubEventAvro avro = captureHubEvent("hub.12345");
        assertThat(avro.getPayload()).isInstanceOf(DeviceRemovedEventAvro.class);
        assertThat(((DeviceRemovedEventAvro) avro.getPayload()).getId()).isEqualTo("sensor.light.3");
        assertThat(serializer.serialize("telemetry.hubs.v1", avro)).isNotEmpty();
    }

    @Test
    void collectScenarioAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub.12345",
                  "type": "SCENARIO_ADDED",
                  "name": "Morning Light",
                  "conditions": [
                    {
                      "sensorId": "sensor.motion.1",
                      "type": "MOTION",
                      "operation": "EQUALS",
                      "value": 1
                    },
                    {
                      "sensorId": "sensor.light.1",
                      "type": "LUMINOSITY",
                      "operation": "LOWER_THAN",
                      "value": 30
                    }
                  ],
                  "actions": [
                    {
                      "sensorId": "sensor.switch.1",
                      "type": "ACTIVATE"
                    }
                  ]
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        HubEventAvro avro = captureHubEvent("hub.12345");
        assertThat(avro.getPayload()).isInstanceOf(ScenarioAddedEventAvro.class);
        ScenarioAddedEventAvro payload = (ScenarioAddedEventAvro) avro.getPayload();
        assertThat(payload.getName()).isEqualTo("Morning Light");
        assertThat(payload.getConditions().get(0).getValue()).isEqualTo(true);
        assertThat(payload.getConditions().get(1).getValue()).isEqualTo(30);
        assertThat(payload.getActions().get(0).getValue()).isNull();
        assertThat(serializer.serialize("telemetry.hubs.v1", avro)).isNotEmpty();
    }

    @Test
    void collectScenarioRemovedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub.12345",
                  "type": "SCENARIO_REMOVED",
                  "name": "Morning Light"
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        HubEventAvro avro = captureHubEvent("hub.12345");
        assertThat(avro.getPayload()).isInstanceOf(ScenarioRemovedEventAvro.class);
        assertThat(((ScenarioRemovedEventAvro) avro.getPayload()).getName()).isEqualTo("Morning Light");
        assertThat(serializer.serialize("telemetry.hubs.v1", avro)).isNotEmpty();
    }

    @Test
    void rejectInvalidScenarioName() throws Exception {
        String json = """
                {
                  "hubId": "hub.12345",
                  "type": "SCENARIO_REMOVED",
                  "name": "ab"
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest());
    }

    private SensorEventAvro captureSensorEvent(String expectedHubId) {
        ArgumentCaptor<SpecificRecordBase> captor = ArgumentCaptor.forClass(SpecificRecordBase.class);
        verify(producer).send(captor.capture(), eq(expectedHubId), any(Instant.class), eq(TopicType.SENSORS_EVENTS));
        return (SensorEventAvro) captor.getValue();
    }

    private HubEventAvro captureHubEvent(String expectedHubId) {
        ArgumentCaptor<SpecificRecordBase> captor = ArgumentCaptor.forClass(SpecificRecordBase.class);
        verify(producer).send(captor.capture(), eq(expectedHubId), any(Instant.class), eq(TopicType.HUBS_EVENTS));
        return (HubEventAvro) captor.getValue();
    }
}
