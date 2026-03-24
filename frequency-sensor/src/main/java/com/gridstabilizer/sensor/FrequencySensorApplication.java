package com.gridstabilizer.sensor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = {"com.gridstabilizer.sensor", "com.gridstabilizer.messaging"})
@EnableScheduling
@EnableConfigurationProperties(SensorProperties.class)
public class FrequencySensorApplication {

    public static void main(String[] args) {
        SpringApplication.run(FrequencySensorApplication.class, args);
    }
}
