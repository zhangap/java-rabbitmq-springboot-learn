package com.example.rabbitlearn.rabbitmqspringbootlearn.consumer;

import com.example.rabbitlearn.rabbitmqspringbootlearn.config.RabbitConfig;
import com.example.rabbitlearn.rabbitmqspringbootlearn.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import com.rabbitmq.client.Channel;

import java.io.IOException;

/**
 * 库存消费者，监听 {@code order.inventory.queue}。
 * <p>
 * 该队列只绑定了 {@code order.paid}，所以只有支付消息会进来。确认模式是手动的，
 * 方法里必须调用 {@code basicAck} 或 {@code basicNack}，否则消息会一直停在 Unacked。
 * prefetch 是 1，同一时刻这个消费者最多拿 1 条未确认消息。
 */
@Component
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);

    /**
     * 按 sku 演示三种结果：
     * <ul>
     *   <li>{@code OUT_OF_STOCK}：业务拒绝，requeue=false，消息进死信队列</li>
     *   <li>{@code SLOW}：先睡 10 秒再确认，这段时间管理台里该队列 Unacked 为 1</li>
     *   <li>其他 sku：扣减成功后 ack</li>
     * </ul>
     * nack 的第三个参数是 requeue。false 表示不放回原队列，于是走队列上配置的死信交换机。
     * 线程被中断时改成 requeue=true，让这条消息还能被重新投递。
     */
    @RabbitListener(queues = RabbitConfig.INVENTORY_QUEUE)
    public void onPaid(OrderEvent event, Channel channel, @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        try {
            if ("OUT_OF_STOCK".equals(event.getSku())) {
                log.warn("[库存] 库存不足，拒绝且不重回队列。orderId={}", event.getOrderId());
                channel.basicNack(deliveryTag, false, false);
                return;
            }
            if ("SLOW".equals(event.getSku())) {
                log.info("[库存] 慢处理 10 秒。现在去管理台看 order.inventory.queue 的 Unacked");
                Thread.sleep(10_000);
            }
            log.info("[库存] 扣减 sku={} x{}，orderId={}", event.getSku(), event.getQuantity(), event.getOrderId());
            channel.basicAck(deliveryTag, false);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            channel.basicNack(deliveryTag, false, true);
        } catch (Exception ex) {
            log.error("[库存] 处理失败 orderId={}", event.getOrderId(), ex);
            channel.basicNack(deliveryTag, false, false);
        }
    }
}
