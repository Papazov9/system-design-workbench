package com.sportingtech.bets.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    OpenAPI api() {
        return new OpenAPI().info(new Info()
                .title("Bet Placement Service")
                .version("0.1.0")
                .description("Sportingtech real-time bet placement (system 01). " +
                             "See md01 for design rationale."));
    }
}
