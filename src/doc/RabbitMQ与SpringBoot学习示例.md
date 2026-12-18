# Spring Boot 集成 RabbitMQ：订单异步处理

按本文从零搭一个 Spring Boot 项目。每一步都是：这一步在学什么、完整代码、做完去哪里核对。

业务场景是电商里最常见的一种：**页面只负责下单和支付，扣库存、加积分、发短信交给消息队列。** 订单数据放在内存里，用来代替数据库，注意力放在 RabbitMQ 上。

例子使用 **topic** 交换机。生产里业务事件大多是这一种：路由键写成 `order.created`、`order.paid`，以后要加消费者，只加绑定，不用改发布方。

---

## 学完后能对上的机制

| 你在例子里看到的现象 | 对应的机制 |
| --- | --- |
| 下单接口马上返回，短信稍后才出现在日志里 | 生产者把消息交给 Broker，不等消费者做完 |
| `order.created` 只有短信日志，`order.paid` 库存、积分、短信都有 | 交换机按路由键把消息拷进匹配的队列 |
| 短信队列有两个消费者，同一条消息只打印 A 或 B 其中一行 | 同一队列的多个消费者在抢消息 |
| 库存、积分、短信都会收到 `order.paid` | 多个队列绑定同一路由键，每个队列一份拷贝 |
| 处理成功后管理台 Ready 仍是 0 | 消费者 `basicAck` 之后，消息才从队列删除 |
| `sku=SLOW` 时库存队列 Unacked 变成 1 | 消息已投递给消费者，但还没 ack |
| `sku=OUT_OF_STOCK` 时出现死信日志 | `basicNack` 且不重新入队，消息进入死信交换机 |
| 发送 `order.cancelled.now` 时确认成功，同时又报无法路由 | 发布确认只说明交换机收到了；mandatory 才会告诉你没有队列接得住 |

四个角色先记住：

```text
生产者  --发到-->  交换机  --按绑定拷贝-->  队列  --投递-->  消费者
                      |                              |
                 路由键 routing key              ack 之后才删除
```

交换机不存消息。队列才存。消费者没 ack 之前，消息算「发出去了但还没处理完」（Unacked）。

---

## 这条业务最后长什么样

```text
POST /api/orders
  路由键 order.created
  交换机 order.topic
        |
        +-- 绑定 order.*      --> order.notify.queue     --> 通知消费者 A 或 B（只有一个拿到）

POST /api/orders/{id}/pay
  路由键 order.paid
  交换机 order.topic
        |
        +-- 绑定 order.paid   --> order.inventory.queue  --> 库存（失败则进死信）
        +-- 绑定 order.paid   --> order.points.queue     --> 积分
        +-- 绑定 order.*      --> order.notify.queue     --> 通知 A 或 B

库存拒绝且不重回队列
  死信交换机 order.dlx
  路由键 order.dead
        |
        +-- order.dead.queue --> 死信消费者（记录，等待补偿）
```

`order.*` 里的 `*` 匹配**一个**单词，所以 `order.created` 和 `order.paid` 都会进通知队列。库存和积分只绑定了完整的 `order.paid`，下单消息到不了它们。

---

## 环境

- JDK 17（不要用 JDK 8 跑这个例子）
- Maven 3.8+
- 本机 RabbitMQ，管理台 <http://localhost:15672>，账号 `guest` / `guest`

本机默认 `java` 是 8。每次新开终端先切到 17：

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

应看到 `17.0.x`。本机 17 的路径是：

```text
/Users/zhangaiping/Library/Java/JavaVirtualMachines/ms-17.0.16/Contents/Home
```

RabbitMQ 管理台右上角能切换 Virtual host。本机 `/` 这个 vhost 里已经有业务队列，例子单独使用 vhost **`learn`**，避免和现有队列混在一起。

---

## 步骤 1：准备学习用的 vhost

这一步在学什么：**vhost 是 Broker 里的隔离空间。** 连接串里的用户名密码只决定能不能连上；有没有权限操作某个 vhost，要单独授权。

```bash
rabbitmqctl list_vhosts | grep -qx learn || rabbitmqctl add_vhost learn
rabbitmqctl set_permissions -p learn guest ".*" ".*" ".*"
```

三条权限分别是 configure、write、read。学习阶段先全开。

打开 <http://localhost:15672> ，右上角 Virtual host 选 `learn`。此时交换机列表里只有 `amq.` 开头的内置交换机，队列是空的。应用启动后，代码会把业务交换机和队列声明出来。

---

## 步骤 2：建立项目目录

在家目录下执行（路径可以改，后面命令跟着改）：

```bash
mkdir -p ~/rabbitmq-springboot-learn/src/main/java/com/example/rabbitlearn/{config,model,service,web,consumer}
mkdir -p ~/rabbitmq-springboot-learn/src/main/resources
cd ~/rabbitmq-springboot-learn
```

做完后的目录：

```text
rabbitmq-springboot-learn/
  pom.xml
  src/main/java/com/example/rabbitlearn/
    RabbitLearnApplication.java
    config/RabbitConfig.java
    model/OrderEvent.java
    service/OrderService.java
    web/OrderController.java
    consumer/InventoryConsumer.java
    consumer/PointsConsumer.java
    consumer/NotifyConsumer.java
    consumer/DeadLetterConsumer.java
  src/main/resources/application.yml
```

用 IDEA 也可以：Spring Initializr，Java 17，Spring Boot 3.5.x，依赖勾选 Spring Web、Spring for RabbitMQ。生成后用下面的文件覆盖同名内容。

---

## 步骤 3：Maven 依赖

这一步在学什么：`spring-boot-starter-amqp` 带来 Spring AMQP 和 RabbitMQ Java 客户端。Web 用来提供下单、支付接口，方便用 curl 触发生产消息。

`pom.xml`：

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.5.16</version>
        <relativePath/>
    </parent>

    <groupId>com.example</groupId>
    <artifactId>rabbitmq-springboot-learn</artifactId>
    <version>1.0.0-SNAPSHOT</version>

    <properties>
        <java.version>17</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-amqp</artifactId>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

---

## 步骤 4：连接与消费参数

这一步在学什么：应用连的是 **5672**（AMQP）。**15672** 只是管理台网页，代码不连它。

`src/main/resources/application.yml`：

```yaml
server:
  port: 18080

spring:
  rabbitmq:
    host: localhost
    port: 5672
    username: guest
    password: guest
    virtual-host: learn
    # 发布确认：Broker 收到消息后回调生产者。correlated 表示能对上是哪一条。
    publisher-confirm-type: correlated
    # 消息到达交换机但没有任何队列匹配时，把消息退回生产者。
    publisher-returns: true
    template:
      mandatory: true
    listener:
      simple:
        # 手动 ack。处理成功才 basicAck，失败才 basicNack。
        acknowledge-mode: manual
        # 每个消费者最多持有 1 条未 ack 的消息，方便在管理台观察 Unacked。
        prefetch: 1
        # 监听方法抛异常时，不要把消息立刻塞回原队列，避免死循环。
        default-requeue-rejected: false
```

端口用 **18080**，避开本机可能已经占用的 8080。

`prefetch: 1` 适合学习和「处理慢、不能一次抓一大批」的任务。吞吐高的消费者生产里常调到几十或几百。prefetch 太大时，消息会堆在某一个消费者本地，其他空闲消费者拿不到。

---

## 步骤 5：启动类

`src/main/java/com/example/rabbitlearn/RabbitLearnApplication.java`：

```java
package com.example.rabbitlearn;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class RabbitLearnApplication {

    public static void main(String[] args) {
        SpringApplication.run(RabbitLearnApplication.class, args);
    }
}
```

`@SpringBootApplication` 会扫描同包和子包。配置类、消费者放在 `com.example.rabbitlearn` 下面才会被注册。

---

## 步骤 6：消息体

这一步在学什么：队列里传的是**业务事件**，不是数据库那一行的全部字段。生产里用 JSON。金额用「分」做整数，避免 `double`。

时间用字符串。自己 `new Jackson2JsonMessageConverter()` 时，默认 ObjectMapper 不认识 `Instant`，写成字符串最省事。

`src/main/java/com/example/rabbitlearn/model/OrderEvent.java`：

```java
package com.example.rabbitlearn.model;

/**
 * 订单事件。生产里创建和支付是两条消息，eventId 各自唯一。
 * 必须有无参构造和 setter，消费者端的 Jackson 才能把 JSON 还原成对象。
 */
public class OrderEvent {

    private String eventId;
    private String orderId;
    private String userId;
    private String sku;
    private int quantity;
    /** 金额，单位：分 */
    private long amountFen;
    /** created 或 paid */
    private String eventType;
    private String occurredAt;

    public OrderEvent() {
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getSku() {
        return sku;
    }

    public void setSku(String sku) {
        this.sku = sku;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public long getAmountFen() {
        return amountFen;
    }

    public void setAmountFen(long amountFen) {
        this.amountFen = amountFen;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getOccurredAt() {
        return occurredAt;
    }

    public void setOccurredAt(String occurredAt) {
        this.occurredAt = occurredAt;
    }
}
```

---

## 步骤 7：声明交换机、队列、绑定

这一步在学什么，也是整个例子的核心。

- **Exchange**：收到消息，按类型和绑定决定拷贝到哪些队列。
- **Queue**：真正存消息。`durable` 表示 Broker 重启后队列还在。
- **Binding**：把队列挂到交换机上，并写上匹配规则。
- **死信**：原队列拒绝消息且不重新入队时，按队列上配置的死信交换机再投递一次。

Topic 的匹配只写在**绑定**上，发送时的路由键是普通字符串：

| 绑定 | 能匹配 | 不能匹配 |
| --- | --- | --- |
| `order.paid` | `order.paid` | `order.created` |
| `order.*` | `order.paid`、`order.created` | `order.paid.timeout`（多了一个单词） |
| `order.#` | `order`、`order.paid`、`order.paid.timeout` | 不以 `order.` 为前缀的键 |

`*` 是一个单词，`#` 是零个或多个单词。本例通知队列用 `order.*`，故意不用 `#`。`order.cancelled` 仍能被 `order.*` 接住；`order.cancelled.now` 有两个单词，才会没有任何队列匹配。

`src/main/java/com/example/rabbitlearn/config/RabbitConfig.java`：

```java
package com.example.rabbitlearn.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.charset.StandardCharsets;

@Configuration
public class RabbitConfig {

    private static final Logger log = LoggerFactory.getLogger(RabbitConfig.class);

    public static final String ORDER_EXCHANGE = "order.topic";
    public static final String DLX_EXCHANGE = "order.dlx";

    public static final String INVENTORY_QUEUE = "order.inventory.queue";
    public static final String POINTS_QUEUE = "order.points.queue";
    public static final String NOTIFY_QUEUE = "order.notify.queue";
    public static final String DEAD_QUEUE = "order.dead.queue";

    public static final String RK_CREATED = "order.created";
    public static final String RK_PAID = "order.paid";
    public static final String RK_DEAD = "order.dead";

    @Bean
    TopicExchange orderExchange() {
        // durable=true：Broker 重启后交换机还在。autoDelete=false：没有队列绑定时也不要删掉。
        return new TopicExchange(ORDER_EXCHANGE, true, false);
    }

    @Bean
    DirectExchange deadLetterExchange() {
        // 死信用 direct 就够：路由键固定是 order.dead。
        return new DirectExchange(DLX_EXCHANGE, true, false);
    }

    @Bean
    Queue inventoryQueue() {
        return QueueBuilder.durable(INVENTORY_QUEUE)
                .deadLetterExchange(DLX_EXCHANGE)
                .deadLetterRoutingKey(RK_DEAD)
                .build();
    }

    @Bean
    Queue pointsQueue() {
        return QueueBuilder.durable(POINTS_QUEUE)
                .deadLetterExchange(DLX_EXCHANGE)
                .deadLetterRoutingKey(RK_DEAD)
                .build();
    }

    @Bean
    Queue notifyQueue() {
        return QueueBuilder.durable(NOTIFY_QUEUE)
                .deadLetterExchange(DLX_EXCHANGE)
                .deadLetterRoutingKey(RK_DEAD)
                .build();
    }

    @Bean
    Queue deadQueue() {
        return QueueBuilder.durable(DEAD_QUEUE).build();
    }

    @Bean
    Binding inventoryBinding(Queue inventoryQueue, TopicExchange orderExchange) {
        return BindingBuilder.bind(inventoryQueue).to(orderExchange).with(RK_PAID);
    }

    @Bean
    Binding pointsBinding(Queue pointsQueue, TopicExchange orderExchange) {
        return BindingBuilder.bind(pointsQueue).to(orderExchange).with(RK_PAID);
    }

    @Bean
    Binding notifyBinding(Queue notifyQueue, TopicExchange orderExchange) {
        // order.* 同时接住 order.created 和 order.paid
        return BindingBuilder.bind(notifyQueue).to(orderExchange).with("order.*");
    }

    @Bean
    Binding deadBinding(Queue deadQueue, DirectExchange deadLetterExchange) {
        return BindingBuilder.bind(deadQueue).to(deadLetterExchange).with(RK_DEAD);
    }

    @Bean
    MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory, MessageConverter jsonMessageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(jsonMessageConverter);
        // 配合 yml 的 publisher-returns。没有匹配队列时触发 returnsCallback。
        template.setMandatory(true);
        // 发布确认：ack=true 只表示交换机收到了消息，不表示已经有队列或消费者。
        template.setConfirmCallback((correlationData, ack, cause) -> {
            String id = correlationData == null ? "-" : correlationData.getId();
            if (ack) {
                log.info("[发布确认] 交换机已收到 id={}", id);
            } else {
                log.error("[发布确认] 交换机拒绝 id={} cause={}", id, cause);
            }
        });
        template.setReturnsCallback(returned -> log.error(
                "[无法路由] exchange={} routingKey={} reply={} body={}",
                returned.getExchange(),
                returned.getRoutingKey(),
                returned.getReplyText(),
                new String(returned.getMessage().getBody(), StandardCharsets.UTF_8)));
        return template;
    }
}
```

应用启动时，Spring 发现这些 Bean，就会在 vhost `learn` 里声明出来。已经存在且参数一致的队列会直接复用。参数不一致（比如后来加上了死信）会启动失败，管理台里删掉旧队列再启动。

消息默认是持久化的：Spring AMQP 发送时 `deliveryMode = persistent`。队列 durable、消息 persistent，Broker 重启后消息还在。消费者没处理完的可靠性，靠的是 ack，不是这两个开关。

---

## 步骤 8：生产者

这一步在学什么：业务代码只认识**交换机 + 路由键**。它不知道后面有几个队列。这就是以后可以单独加「开发票」「写 ES」消费者的原因。

`CorrelationData` 的 id 会回到发布确认日志里，用来对上是哪一次发送。

`src/main/java/com/example/rabbitlearn/service/OrderService.java`：

```java
package com.example.rabbitlearn.service;

import com.example.rabbitlearn.config.RabbitConfig;
import com.example.rabbitlearn.model.OrderEvent;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class OrderService {

    private final RabbitTemplate rabbitTemplate;
    /** 代替订单表。进程一停数据就没了，只为让支付接口能找到刚下的单。 */
    private final Map<String, OrderEvent> orders = new ConcurrentHashMap<>();

    public OrderService(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public OrderEvent createOrder(String userId, String sku, int quantity, long amountFen) {
        OrderEvent event = baseEvent(userId, sku, quantity, amountFen);
        event.setEventType("created");
        orders.put(event.getOrderId(), event);
        publish(RabbitConfig.RK_CREATED, event);
        return event;
    }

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

    /** 故意发一个没有绑定的路由键，用来观察「确认成功」和「无法路由」同时出现。 */
    public void publishUnroutable() {
        OrderEvent event = baseEvent("u1001", "SKU-NONE", 1, 100);
        event.setEventType("cancelled");
        // order.* 只能多匹配一个单词，order.cancelled.now 两个单词，库存/积分/通知都接不住。
        publish("order.cancelled.now", event);
    }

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

    private void publish(String routingKey, OrderEvent event) {
        CorrelationData correlation = new CorrelationData(event.getOrderId() + ":" + routingKey);
        rabbitTemplate.convertAndSend(RabbitConfig.ORDER_EXCHANGE, routingKey, event, correlation);
    }
}
```

接口返回的时候，发布确认回调可能还没执行。看控制台里的 `[发布确认]`，不要只看 HTTP 响应。

---

## 步骤 9：用接口把业务触发出来

`src/main/java/com/example/rabbitlearn/web/OrderController.java`：

```java
package com.example.rabbitlearn.web;

import com.example.rabbitlearn.model.OrderEvent;
import com.example.rabbitlearn.service.OrderService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping("/orders")
    public OrderEvent create(@RequestBody CreateOrderRequest request) {
        if (request.userId == null || request.sku == null || request.quantity == null || request.amountFen == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "userId、sku、quantity、amountFen 都要传");
        }
        return orderService.createOrder(request.userId, request.sku, request.quantity, request.amountFen);
    }

    @PostMapping("/orders/{orderId}/pay")
    public OrderEvent pay(@PathVariable String orderId) {
        OrderEvent paid = orderService.payOrder(orderId);
        if (paid == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "订单不存在: " + orderId);
        }
        return paid;
    }

    @PostMapping("/demo/unroutable")
    public String unroutable() {
        orderService.publishUnroutable();
        return "已发送 order.cancelled.now，请看控制台的发布确认和无法路由";
    }

    public static class CreateOrderRequest {
        public String userId;
        public String sku;
        public Integer quantity;
        public Long amountFen;
    }
}
```

三个特殊 `sku`，后面的步骤会用到：

| sku | 支付后库存消费者怎么做 |
| --- | --- |
| 普通编码，如 `SKU-10086` | 扣库存并 ack |
| `OUT_OF_STOCK` | 拒绝消息，进入死信 |
| `SLOW` | 先睡 10 秒，这段时间队列上能看到 Unacked |

---

## 步骤 10：四个消费者

这一步在学什么：

- `@RabbitListener` 启动后会作为消费者连上队列。
- `acknowledge-mode: manual` 时，方法正常返回**不会**自动 ack，必须自己 `basicAck` / `basicNack`。
- `basicAck(tag, false)` 的 `false` 表示只确认这一条。
- `basicNack(tag, false, false)` 的最后一个 `false` 是 **requeue**：不放回原队列。队列配了死信，消息就去死信交换机；没配就会被丢弃。
- 三个业务队列各有自己的一份消息。库存 nack，不会让积分和短信跟着失败。

同一条消息投递失败、消费者进程在 ack 前挂掉，Broker 都会重新投递。所以真正扣库存前要用 `orderId` 做幂等。本例只打日志，把这个规则记在注释里。

### 库存

`src/main/java/com/example/rabbitlearn/consumer/InventoryConsumer.java`：

```java
package com.example.rabbitlearn.consumer;

import com.example.rabbitlearn.config.RabbitConfig;
import com.example.rabbitlearn.model.OrderEvent;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);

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
```

### 积分

`src/main/java/com/example/rabbitlearn/consumer/PointsConsumer.java`：

```java
package com.example.rabbitlearn.consumer;

import com.example.rabbitlearn.config.RabbitConfig;
import com.example.rabbitlearn.model.OrderEvent;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class PointsConsumer {

    private static final Logger log = LoggerFactory.getLogger(PointsConsumer.class);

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
```

### 通知：同一个队列上的两个消费者

`src/main/java/com/example/rabbitlearn/consumer/NotifyConsumer.java`：

```java
package com.example.rabbitlearn.consumer;

import com.example.rabbitlearn.config.RabbitConfig;
import com.example.rabbitlearn.model.OrderEvent;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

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
```

同一个进程里两个 `@RabbitListener` 监听同一队列，效果和起两个服务实例一样：Broker 把一条消息只给其中一个。多调几次下单，A 和 B 都会出现，但**同一次请求不会两行都有**。

### 死信

`src/main/java/com/example/rabbitlearn/consumer/DeadLetterConsumer.java`：

```java
package com.example.rabbitlearn.consumer;

import com.example.rabbitlearn.config.RabbitConfig;
import com.example.rabbitlearn.model.OrderEvent;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class DeadLetterConsumer {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterConsumer.class);

    @RabbitListener(queues = RabbitConfig.DEAD_QUEUE)
    public void onDead(OrderEvent event, Channel channel, @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        // 生产里这里会落库、告警、人工或定时补偿。补偿成功后再 ack。
        log.error("[死信] 待补偿 orderId={} sku={} eventType={}",
                event.getOrderId(), event.getSku(), event.getEventType());
        channel.basicAck(deliveryTag, false);
    }
}
```

---

## 步骤 11：启动，并到管理台核对拓扑

```bash
cd ~/rabbitmq-springboot-learn
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
mvn spring-boot:run
```

看到 `Tomcat started on port 18080` 后，打开管理台，**右上角 vhost 选 `learn`**。

Exchanges：

| 名字 | 类型 |
| --- | --- |
| `order.topic` | topic |
| `order.dlx` | direct |

点进 `order.topic`，Bindings 里应有三条：`order.paid` 到库存、`order.paid` 到积分、`order.*` 到通知。

Queues：

| 队列 | Consumers |
| --- | --- |
| `order.notify.queue` | 2 |
| `order.inventory.queue` | 1 |
| `order.points.queue` | 1 |
| `order.dead.queue` | 1 |

Consumers 不是 2 和 1，说明应用没连上 `learn`，或启动报错了。先看启动日志，再看 vhost 有没有选错。

---

## 步骤 12：下单，只通知

新开一个终端：

```bash
curl -s -X POST http://localhost:18080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"userId":"u1001","sku":"SKU-10086","quantity":2,"amountFen":19900}'
```

记下返回里的 `orderId`。

应用日志里这一次只有：

- 一行 `[发布确认] 交换机已收到 id=<orderId>:order.created`
- 一行 `[通知-A]` **或** `[通知-B]`，`eventType=created`

没有库存、没有积分。因为这两个队列的绑定是 `order.paid`，匹配不上 `order.created`。

这就是 topic：发布方路由键不变，匹配规则写在绑定上。

---

## 步骤 13：支付，三个业务各处理一份

把上一步的订单号代进去：

```bash
curl -s -X POST http://localhost:18080/api/orders/<orderId>/pay
```

日志里应同时出现（通知仍然只有 A 或 B 其中一个）：

```text
[发布确认] 交换机已收到 id=<orderId>:order.paid
[库存] 扣减 sku=SKU-10086 x2
[积分] 用户 u1001 增加 199 分
[通知-A 或 B] eventType=paid，给用户 u1001 发短信
```

三条业务日志的先后不固定。三个队列是三条独立的消息，谁先被调度谁先打印。

再发两次下单。通知日志里 A、B 都会出现，每次仍只有一个。管理台 `order.notify.queue` 的 Consumers 保持 2。

对照：

| 做法 | 结果 |
| --- | --- |
| 一个交换机、多个队列、绑定到同一个路由键 | 每个队列都有一份，库存和短信互不影响 |
| 一个队列、多个消费者 | 一份消息只被其中一个消费者处理，用来分担压力 |

---

## 步骤 14：库存失败，消息进入死信

```bash
curl -s -X POST http://localhost:18080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"userId":"u1001","sku":"OUT_OF_STOCK","quantity":1,"amountFen":8800}'
```

用返回的 `orderId` 再支付：

```bash
curl -s -X POST http://localhost:18080/api/orders/<orderId>/pay
```

日志：

```text
[库存] 库存不足，拒绝且不重回队列
[死信] 待补偿 orderId=... sku=OUT_OF_STOCK eventType=paid
[积分] 用户 u1001 增加 88 分
[通知-A 或 B] eventType=paid
```

积分和短信仍然成功。库存那一份被 nack 后，原队列不要了，`order.dlx` 按 `order.dead` 送进 `order.dead.queue`。

想在管理台**看见消息本体**而不是只看日志：暂时注释掉 `DeadLetterConsumer` 上的 `@RabbitListener`，重启，再付一次 `OUT_OF_STOCK`。`order.dead.queue` 的 Ready 变成 1。点队列名，Get messages，能看到原来的 JSON，头里还有 `x-death`（从哪个队列、什么原因死掉的）。看完把注解加回去。

---

## 步骤 15：慢处理时看 Unacked

先打开管理台，进入 vhost `learn` 的队列 `order.inventory.queue`，准备看 Ready / Unacked。

```bash
curl -s -X POST http://localhost:18080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"userId":"u1001","sku":"SLOW","quantity":1,"amountFen":1000}'
```

支付返回的订单：

```bash
curl -s -X POST http://localhost:18080/api/orders/<orderId>/pay
```

10 秒内刷新这个队列：

- Unacked = 1：消息已经交给库存消费者，还没 ack
- 积分队列、通知队列已经处理完，Ready 和 Unacked 都是 0

10 秒后库存日志打印「扣减」，Unacked 回到 0。

如果在这 10 秒里杀掉应用进程，Broker 会把这条 Unacked 重新变成 Ready，下次有消费者再投递。这就是「没 ack 就可能再来一次」，也是消费者必须按 `orderId` 幂等的原因。

---

## 步骤 16：交换机收到了，但没有队列要

```bash
curl -s -X POST http://localhost:18080/api/demo/unroutable
```

控制台两行都会出现：

```text
[发布确认] 交换机已收到 id=...:order.cancelled.now
[无法路由] exchange=order.topic routingKey=order.cancelled.now reply=NO_ROUTE
```

`order.*` 只多匹配一个单词，所以 `order.created`、`order.paid`、`order.cancelled` 都能进通知队列。`order.cancelled.now` 有两个单词，对不上 `order.*`，也对不上 `order.paid`。

于是同时发生两件事：

- 发布确认 ack：`order.topic` 这个交换机收到了
- 无法路由 NO_ROUTE：没有任何绑定接得住

生产里如果忘了 `mandatory`，这种消息会被交换机悄悄丢掉，发布确认仍然是成功。确认成功只说明到了交换机。

---

## 步骤 17：把一条消息的一生串起来

以支付为例，`sku` 为普通商品：

1. `OrderController` 收到 HTTP 请求，`OrderService` 在内存里记下「已支付」。
2. `RabbitTemplate` 把 `OrderEvent` 转成 JSON，发给 `order.topic`，路由键 `order.paid`。Channel 上带了 mandatory 和确认。
3. Broker 把消息写入交换机，回调 `[发布确认] ack`。
4. 交换机查看绑定，把**同一份内容拷贝**进三个队列：库存、积分、通知。
5. 每个队列按 prefetch 把消息推给自己的消费者，状态变为 Unacked。
6. 业务方法做完，`basicAck`。Broker 从该队列删除这一份。
7. 通知队列有两个消费者，这一份只进入其中一个的方法。

`sku=OUT_OF_STOCK` 时，第 6 步换成 `basicNack(requeue=false)`。库存队列删除这一份，并按死信参数再发给 `order.dlx`。积分和通知那两份已经在第 4 步独立存在，继续走自己的 ack。

---

## 和另外两种 type 怎么选

| type | 什么时候用 | 本例如果换成它 |
| --- | --- | --- |
| topic | 业务事件，路由键会按「业务.动作」往下长 | 现在这套。`order.*` 能同时接创建和支付 |
| direct | 路由键完全固定，例如任务就投到某一个队列名 | 通知队列没法用一个绑定接住两种事件，得绑两次精确键 |
| fanout | 不看路由键，绑上的队列全都要 | 下单也会把消息拷给库存和积分，和本例的分流相反 |
| headers | 按消息头匹配 | 日常业务几乎不用 |

direct 的精确匹配，topic 写完整路由键也能做到。所以业务事件统一用 topic，少维护一种交换机。

---

## 生产里这个例子还没做的事

本例把机制走通即可。真正上线时，同一套拓扑上通常还要补：

- 消费者按 `orderId`（或 `eventId`）做幂等。nack、进程崩溃、网络重连都会造成再次投递。
- 发布确认失败要有补偿：订单已落库，但 `[发布确认]` 是拒绝，需要重发或记一张待发送表。接口返回成功，只表示本进程把消息交给了客户端库。
- 死信不要只打日志。落一张补偿表，并告警。死信消费者自己失败时，还要避免再次死循环。
- 每个业务队列限制长度或消息存活时间，防止下游长期不可用时把磁盘打满。
- 管理台的队列、消费者数量、Ready 堆积、死信数量要进监控。

---

## 常见问题

**启动报 `Unsupported class file major version` 或语法错误**  
终端里的 `java -version` 仍是 1.8。重新 `export JAVA_HOME=$(/usr/libexec/java_home -v 17)` 后再 `mvn spring-boot:run`。IDEA 的 Project SDK 也要选 17。

**启动报 `ACCESS_REFUSED`，vhost `learn`**  
步骤 1 的 `add_vhost` 和 `set_permissions` 没做成。`rabbitmqctl list_vhosts` 里要能看到 `learn`。

**启动报 `inequivalent arg`**  
同名队列已经存在，但死信参数和代码不一致。管理台选中 `learn`，删掉 `order.` 开头的那几个队列，再启动。

**curl 成功，消费者没有日志**  
管理台右上角是不是还停在 `/`。业务队列在 `learn`。再看 Consumers 列是不是 0。

**改了绑定，管理台没变化**  
队列参数能在启动时声明，绑定也会声明。旧的多余绑定不会自动删除。在管理台 Unbind 掉不要的那条，或删队列让启动时重建。

**本机已经有 RabbitMQ 时，不要再 `docker compose up` 占 5672。**  
5672 被占用时后启动的那份会失败，代码也会连错实例。本机用现成的 Broker 即可。

如果换一台没有 RabbitMQ 的机器，再用 Docker，并且不要用 `guest` 从宿主机去连容器（Broker 会把这条连接当成非本机，拒绝 guest）：

```yaml
services:
  rabbitmq:
    image: rabbitmq:4.1-management
    ports:
      - "5672:5672"
      - "15672:15672"
    environment:
      RABBITMQ_DEFAULT_USER: learn
      RABBITMQ_DEFAULT_PASS: learn123
```

这时 `application.yml` 的用户名、密码改成 `learn` / `learn123`，vhost 用默认的 `/`，步骤 1 可以不做。
