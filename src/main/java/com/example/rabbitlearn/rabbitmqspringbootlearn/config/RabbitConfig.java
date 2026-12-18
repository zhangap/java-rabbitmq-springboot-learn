package com.example.rabbitlearn.rabbitmqspringbootlearn.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.charset.StandardCharsets;

/**
 * 声明本演示用到的交换机、队列、绑定，以及发消息用的 {@link RabbitTemplate}。
 * <p>
 * 拓扑：
 * <pre>
 * 生产者 --order.created / order.paid--> order.topic
 *      |-- order.paid --> order.inventory.queue   库存（支付后扣减）
 *      |-- order.paid --> order.points.queue      积分（支付后加分）
 *      `-- order.*    --> order.notify.queue      通知（创建和支付都收）
 *
 * 业务队列 nack 且不重回队列 --> order.dlx（路由键 order.dead）--> order.dead.queue
 * </pre>
 * 启动时 Spring 会按这些 {@code @Bean} 在 Broker 上创建或核对同名资源。队列名、交换机名同时被监听器和发送方引用，所以集中放在常量里。
 */
@Configuration
public class RabbitConfig {

    private static final Logger log = LoggerFactory.getLogger(RabbitConfig.class);

    /** 订单业务交换机，topic 类型，按路由键模式分发。 */
    public static final String ORDER_EXCHANGE = "order.topic";

    /** 死信交换机。业务队列拒绝消息后，Broker 把消息转到这里。 */
    public static final String DLX_EXCHANGE = "order.dlx";

    public static final String INVENTORY_QUEUE = "order.inventory.queue";

    public static final String POINTS_QUEUE = "order.points.queue";

    public static final String NOTIFY_QUEUE = "order.notify.queue";

    public static final String DEAD_QUEUE = "order.dead.queue";

    /** 下单成功。目前只有通知队列的 {@code order.*} 能匹配到它。 */
    public static final String RK_CREATED = "order.created";

    /** 支付成功。库存、积分按这个键精确绑定，通知队列用 {@code order.*} 也能收到。 */
    public static final String RK_PAID = "order.paid";

    /** 死信固定路由键。三个业务队列的 x-dead-letter-routing-key 都是它。 */
    public static final String RK_DEAD = "order.dead";

    /**
     * 订单 topic 交换机。
     * durable=true：Broker 重启后交换机还在。autoDelete=false：没有队列绑定时也不要删掉。
     */
    @Bean
    TopicExchange orderExchange() {
        return new TopicExchange(ORDER_EXCHANGE, true, false);
    }

    /**
     * 死信交换机用 direct 即可，因为死信只有一条固定路由键 {@code order.dead}。
     */
    @Bean
    DirectExchange deadLetterExchange() {
        return new DirectExchange(DLX_EXCHANGE, true, false);
    }

    /**
     * 库存队列。消费者拒绝且 requeue=false 时，消息进入死信交换机，路由键为 {@code order.dead}。
     */
    @Bean
    Queue inventoryQueue() {
        return QueueBuilder.durable(INVENTORY_QUEUE).deadLetterExchange(DLX_EXCHANGE).deadLetterRoutingKey(RK_DEAD).build();
    }

    /** 积分队列，死信规则与库存队列相同。 */
    @Bean
    Queue pointsQueue() {
        return QueueBuilder.durable(POINTS_QUEUE).deadLetterExchange(DLX_EXCHANGE).deadLetterRoutingKey(RK_DEAD).build();
    }

    /** 通知队列，死信规则与库存队列相同。 */
    @Bean
    Queue notifyQueue() {
        return QueueBuilder.durable(NOTIFY_QUEUE).deadLetterExchange(DLX_EXCHANGE).deadLetterRoutingKey(RK_DEAD).build();
    }

    /**
     * 死信落地队列。这里不再配置死信交换机，避免补偿失败时消息在死信之间来回打转。
     */
    @Bean
    Queue deadQueue() {
        return QueueBuilder.durable(DEAD_QUEUE).build();
    }

    /** 支付消息进库存队列。参数名必须和上面的 {@code @Bean} 方法名一致，Spring 才能在多个 Queue 里选对。 */
    @Bean
    Binding inventoryBinding(Queue inventoryQueue, TopicExchange orderExchange) {
        return BindingBuilder.bind(inventoryQueue).to(orderExchange).with(RK_PAID);
    }

    /** 支付消息进积分队列。 */
    @Bean
    Binding pointsBinding(Queue pointsQueue, TopicExchange orderExchange) {
        return BindingBuilder.bind(pointsQueue).to(orderExchange).with(RK_PAID);
    }

    /**
     * {@code order.*} 只匹配一个单词，所以能接到 {@code order.created} 和 {@code order.paid}，
     * 接不到 {@code order.cancelled.now}（那是演示「无法路由」用的）。
     */
    @Bean
    Binding notifyBinding(Queue notifyQueue, TopicExchange orderExchange) {
        return BindingBuilder.bind(notifyQueue).to(orderExchange).with("order.*");
    }

    /** 死信交换机上，只有路由键 {@code order.dead} 的消息进入死信队列。 */
    @Bean
    Binding deadBinding(Queue deadQueue, DirectExchange deadLetterExchange) {
        return BindingBuilder.bind(deadQueue).to(deadLetterExchange).with(RK_DEAD);
    }

    /**
     * 把 {@link com.example.rabbitlearn.rabbitmqspringbootlearn.model.OrderEvent} 转成 JSON。
     * Boot 4 使用 Jackson 3，对应的是 {@link JacksonJsonMessageConverter}，不是旧的 Jackson2 转换器。
     */
    @Bean
    MessageConverter jsonMessageConverter() {
        return new JacksonJsonMessageConverter();
    }

    /**
     * 发送模板。开启 mandatory 后，交换机收到了消息但没有队列匹配时，会回调 returnsCallback。
     * confirmCallback 只说明交换机是否收下，不能说明有没有队列消费到。
     */
    @Bean
    RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory, MessageConverter jsonMessageConverter) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
        rabbitTemplate.setMessageConverter(jsonMessageConverter);
        rabbitTemplate.setMandatory(true);

        rabbitTemplate.setConfirmCallback((correlationData, ack, cause) -> {
            String id = correlationData == null ? "-" : correlationData.getId();
            if (ack) {
                log.info("[发布确认] 交换机已收到 id={}", id);
            } else {
                log.error("[发布确认] 交换机拒绝 id={} cause={}", id, cause);
            }
        });

        rabbitTemplate.setReturnsCallback(returned -> log.error(
                "[无法路由] exchange={} routingKey={} reply={} body={}",
                returned.getExchange(),
                returned.getRoutingKey(),
                returned.getReplyText(),
                new String(returned.getMessage().getBody(), StandardCharsets.UTF_8)));
        return rabbitTemplate;
    }

}
