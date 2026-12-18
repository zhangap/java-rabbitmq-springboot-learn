package com.example.rabbitlearn.rabbitmqspringbootlearn.consumer;

import com.example.rabbitlearn.rabbitmqspringbootlearn.config.RabbitConfig;
import com.example.rabbitlearn.rabbitmqspringbootlearn.model.OrderEvent;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * 通知消费者，监听 {@code order.notify.queue}。
 * <p>
 * 队列绑定的是 {@code order.*}，下单和支付都会进来。下面两个 {@code @RabbitListener} 监听同一个队列，
 * 是竞争消费者：一条消息只会被 A 或 B 其中之一拿到，不会两个都收到。
 */
@Component
public class NotifyConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotifyConsumer.class);

    @RabbitListener(queues = RabbitConfig.NOTIFY_QUEUE)
    public void consumerA(OrderEvent event, Channel channel, @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        handle("A", event, channel, deliveryTag);
    }

    @RabbitListener(queues = RabbitConfig.NOTIFY_QUEUE)
    public void consumerB(OrderEvent event, Channel channel, @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        handle("B", event, channel, deliveryTag);
    }

    /** 模拟发短信。失败则 nack 且不重回原队列，消息转到死信队列。 */
    private void handle(String name, OrderEvent event, Channel channel, long deliveryTag) throws IOException {
        try {
            log.info("[通知-{}] eventType={}，给用户 {} 发短信，orderId={}",
                    name, event.getEventType(), event.getUserId(), event.getOrderId());
            channel.basicAck(deliveryTag, false);
        } catch (Exception ex) {
            log.error("[通知-{}] 处理失败 orderId={}", name, event.getOrderId(), ex);
            channel.basicNack(deliveryTag, false, false);
        }
    }
}
