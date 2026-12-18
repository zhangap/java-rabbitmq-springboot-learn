package com.example.rabbitlearn.rabbitmqspringbootlearn.model;

/**
 * 在消息里传递的订单事件。
 * <p>
 * 下单和支付是两条独立消息，各自有自己的 {@code eventId}。同一笔订单用 {@code orderId} 串起来。
 * 消费者要把 JSON 还原成对象，所以必须保留无参构造和 setter，不能只写有参构造。
 */
public class OrderEvent {

    /** 本条消息的唯一编号，用来区分「同一订单的不同事件」。 */
    private String eventId;

    /** 订单号。支付事件会沿用下单时生成的这个值。 */
    private String orderId;

    private String userId;

    /** 商品编码。库存消费者用特殊值做演示：{@code OUT_OF_STOCK} 拒绝，{@code SLOW} 慢处理。 */
    private String sku;

    private int quantity;

    /** 金额，单位：分。积分按 {@code amountFen / 100} 计算。 */
    private long amountFen;

    /** 事件类型：{@code created}、{@code paid}，无法路由演示里是 {@code cancelled}。 */
    private String eventType;

    /** 事件发生时间，ISO-8601 字符串。 */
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
