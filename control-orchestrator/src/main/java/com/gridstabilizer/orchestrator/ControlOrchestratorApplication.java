package com.gridstabilizer.orchestrator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = {"com.gridstabilizer.orchestrator", "com.gridstabilizer.messaging"})
@EnableScheduling
@EnableConfigurationProperties(ControlProperties.class)
public class ControlOrchestratorApplication {

    public static void main(String[] args) {
        SpringApplication.run(ControlOrchestratorApplication.class, args);
    }
}
