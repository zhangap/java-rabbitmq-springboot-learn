package com.example.rabbitlearn.rabbitmqspringbootlearn;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 启动入口。
 * <p>
 * {@code @SpringBootApplication} 会扫描本包及子包，把 config、web、service、consumer 里的 Bean 注册进来，
 * 并按 {@code application.properties} 连接 RabbitMQ、启动 18080 端口。
 * 本项目演示一条订单消息如何经过 topic 交换机分发给库存、积分、通知，失败后再进死信队列。
 */
@SpringBootApplication
public class RabbitmqSpringbootLearnApplication {

    public static void main(String[] args) {
        SpringApplication.run(RabbitmqSpringbootLearnApplication.class, args);
    }

}
