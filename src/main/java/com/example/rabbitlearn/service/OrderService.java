package com.example.rabbitlearn.rabbitmqspringbootlearn.service;


import com.example.rabbitlearn.rabbitmqspringbootlearn.config.RabbitConfig;
import com.example.rabbitlearn.rabbitmqspringbootlearn.model.OrderEvent;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 订单的内存实现，只负责把下单、支付变成消息发出去。
 * <p>
 * {@link #orders} 存在进程里，重启就丢。支付接口靠它找回刚才创建的订单，演示里没有数据库。
 * 真正发出去的是 {@link OrderEvent}，后续扣库存、加积分、发通知都由消费者异步完成。
 */
@Service
public class OrderService {

    private final RabbitTemplate rabbitTemplate;

    /** key 是 orderId。下单写入，支付时读出来再发一条 paid 事件。 */
    private final Map<String, OrderEvent> orders = new ConcurrentHashMap<>();

    public OrderService(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    /**
     * 下单：生成 created 事件，先记在内存里，再按 {@code order.created} 发到订单交换机。
     * 这条路由键目前只有通知队列能收到。
     */
    public OrderEvent createOrder(String userId, String sku, int quantity, long amountFen) {
        OrderEvent orderEvent = baseEvent(userId, sku, quantity, amountFen);
        orderEvent.setEventType("created");
        orders.put(orderEvent.getOrderId(), orderEvent);
        publish(RabbitConfig.RK_CREATED, orderEvent);
        return orderEvent;
    }

    /**
     * 支付：必须先下过单。新事件沿用原来的 orderId，但 eventId 重新生成，表示这是另一条消息。
     * 路由键 {@code order.paid} 会同时进库存、积分和通知队列。
     *
     * @return 订单不存在时返回 null，由接口层转成 404
     */
    public OrderEvent payOrder(String orderId) {
        OrderEvent created = orders.get(orderId);
        if (created == null) {
            return null;
        }
        OrderEvent paid = baseEvent(created.getUserId(), created.getSku(), created.getQuantity(), created.getAmountFen());
        paid.setOrderId(orderId);
        paid.setEventType("paid");
        orders.put(orderId, paid);
        publish(RabbitConfig.RK_PAID, paid);
        return paid;
    }

    /**
     * 故意发一个没有队列能接住的路由键，用来同时看到「交换机已确认」和「无法路由」。
     * {@code order.*} 只匹配一个单词，{@code order.cancelled.now} 有两个单词，库存、积分、通知都接不住。
     */
    public void publishUnroutable() {
        OrderEvent event = baseEvent("u1001", "SKU-NONE", 1, 100);
        event.setEventType("cancelled");
        publish("order.cancelled.now", event);
    }

    /** 填公共字段。orderId 只取 UUID 前 8 位，方便在日志和管理台里辨认。 */
    private OrderEvent baseEvent(String userId, String sku, int quantity, long amountFen) {
        OrderEvent event = new OrderEvent();
        event.setEventId(UUID.randomUUID().toString());
        event.setOrderId(UUID.randomUUID().toString().substring(0, 8));
        event.setUserId(userId);
        event.setSku(sku);
        event.setQuantity(quantity);
        event.setAmountFen(amountFen);
        event.setOccurredAt(Instant.now().toString());
        return event;
    }

    /**
     * 发到 {@code order.topic}。CorrelationData 的 id 写成 {@code orderId:routingKey}，
     * 发布确认日志里就能对上是哪一笔、哪一种事件。
     */
    private void publish(String routingKey, OrderEvent orderEvent) {
        CorrelationData correlationData = new CorrelationData(orderEvent.getOrderId() + ":" + routingKey);
        rabbitTemplate.convertAndSend(RabbitConfig.ORDER_EXCHANGE, routingKey, orderEvent, correlationData);
    }
}
