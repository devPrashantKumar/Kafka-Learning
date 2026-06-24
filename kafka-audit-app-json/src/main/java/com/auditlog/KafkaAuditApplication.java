package com.auditlog;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class KafkaAuditApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaAuditApplication.class, args);
    }
}
