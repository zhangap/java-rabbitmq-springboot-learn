package com.example.rabbitlearn.rabbitmqspringbootlearn;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * 只验证 Spring 容器能起来。会按 application.properties 去连 RabbitMQ，
 * Broker 或 learn 虚拟主机不可用时，这个测试会失败。
 */
@SpringBootTest
class RabbitmqSpringbootLearnApplicationTests {

    @Test
    void contextLoads() {
    }

}
