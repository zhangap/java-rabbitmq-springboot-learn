package com.example.rabbitlearn.rabbitmqspringbootlearn.web;

import com.example.rabbitlearn.rabbitmqspringbootlearn.model.OrderEvent;
import com.example.rabbitlearn.rabbitmqspringbootlearn.service.OrderService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/**
 * 给浏览器或 curl 用的入口，本身不处理库存和积分，只调用 {@link OrderService} 把消息发出去。
 * <p>
 * 三个接口：
 * <ul>
 *   <li>{@code POST /api/orders} 下单，路由键 order.created</li>
 *   <li>{@code POST /api/orders/{orderId}/pay} 支付，路由键 order.paid</li>
 *   <li>{@code POST /api/demo/unroutable} 发一条没有队列能接的消息</li>
 * </ul>
 */
@RestController
@RequestMapping("/api")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /** 校验四个字段都在，然后下单。返回值里的 orderId 就是后面支付要用的路径参数。 */
    @PostMapping("/orders")
    public OrderEvent create(@RequestBody CreateOrderRequest request) {
        if (request.userId == null || request.sku == null || request.quantity == null || request.amountFen == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "userId、sku、quantity、amountFen 都要传");
        }
        return orderService.createOrder(request.userId, request.sku, request.quantity, request.amountFen);
    }

    /** 内存里找不到这笔订单时返回 404。进程重启后之前的订单也会找不到。 */
    @PostMapping("/orders/{orderId}/pay")
    public OrderEvent pay(@PathVariable String orderId) {
        OrderEvent paid = orderService.payOrder(orderId);
        if (paid == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "订单不存在: " + orderId);
        }
        return paid;
    }

    /** 演示发布确认成功、但消息无法路由。结果看控制台，不看这个返回字符串。 */
    @PostMapping("/demo/unroutable")
    public String unroutable() {
        orderService.publishUnroutable();
        return "已发送 order.cancelled.now，请看控制台的发布确认和无法路由";
    }

    /** 下单请求体。字段公开，方便 Jackson 直接绑定 JSON，没有额外的 getter。 */
    public static class CreateOrderRequest {
        public String userId;
        public String sku;
        public Integer quantity;
        public Long amountFen;
    }
}
