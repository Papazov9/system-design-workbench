package com.sportingtech.bets;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class BetsApplication {

    public static void main(String[] args) {
        SpringApplication.run(BetsApplication.class, args);
    }
}
