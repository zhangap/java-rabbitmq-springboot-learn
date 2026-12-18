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
 * 积分消费者，监听 {@code order.points.queue}。
 * <p>
 * 和库存一样，只接收支付消息。这里把金额（分）除以 100 当成积分，只打日志，不落库。
 * 处理失败时 nack 且不重回队列，消息会进入死信队列。
 */
@Component
public class PointsConsumer {

    private static final Logger log = LoggerFactory.getLogger(PointsConsumer.class);

    /** basicAck / basicNack 的第二个参数 multiple=false，只确认当前这一条，不连带更早的消息。 */
    @RabbitListener(queues = RabbitConfig.POINTS_QUEUE)
    public void onPaid(OrderEvent event, Channel channel, @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        try {
            long points = event.getAmountFen() / 100;
            log.info("[积分] 用户 {} 增加 {} 分，orderId={}", event.getUserId(), points, event.getOrderId());
            channel.basicAck(deliveryTag, false);
        } catch (Exception ex) {
            log.error("[积分] 处理失败 orderId={}", event.getOrderId(), ex);
            channel.basicNack(deliveryTag, false, false);
        }
    }
}
