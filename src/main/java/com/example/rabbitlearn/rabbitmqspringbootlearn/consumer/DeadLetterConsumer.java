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
 * 死信消费者，监听 {@code order.dead.queue}。
 * <p>
 * 业务队列执行 {@code basicNack(tag, false, false)} 后，Broker 按队列上的死信参数
 * 把消息送到 {@code order.dlx}，再由路由键 {@code order.dead} 落进这个队列。
 * 库存不足（sku=OUT_OF_STOCK）就是一条会走到这里的路径。
 */
@Component
public class DeadLetterConsumer {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterConsumer.class);

    /**
     * 演示里直接打日志并 ack。生产环境应先落库或告警，补偿成功后再确认，
     * 否则消息被确认后就从 Broker 消失了。
     */
    @RabbitListener(queues = RabbitConfig.DEAD_QUEUE)
    public void onDead(OrderEvent event, Channel channel, @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        log.error("[死信] 待补偿 orderId={} sku={} eventType={}",
                event.getOrderId(), event.getSku(), event.getEventType());
        channel.basicAck(deliveryTag, false);
    }
}
