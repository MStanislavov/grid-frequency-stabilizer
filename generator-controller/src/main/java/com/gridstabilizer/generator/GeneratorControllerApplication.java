package com.gridstabilizer.generator;

import com.gridstabilizer.idempotency.IdempotencyProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = {
        "com.gridstabilizer.generator",
        "com.gridstabilizer.messaging",
        "com.gridstabilizer.idempotency"
})
@EntityScan(basePackages = {"com.gridstabilizer.generator", "com.gridstabilizer.idempotency"})
@EnableJpaRepositories(basePackages = {"com.gridstabilizer.generator", "com.gridstabilizer.idempotency"})
@EnableScheduling
@EnableConfigurationProperties(IdempotencyProperties.class)
public class GeneratorControllerApplication {

    public static void main(String[] args) {
        SpringApplication.run(GeneratorControllerApplication.class, args);
    }
}
