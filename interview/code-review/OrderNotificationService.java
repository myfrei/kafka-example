package com.kafka.demo.review;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Сервис читает заказы из топика "orders", списывает деньги через биллинг
 * и публикует уведомление в топик "notifications".
 *
 * Код прислан на ревью «как есть» из одного продакшен-сервиса.
 * Задача: найти проблемы, объяснить, чем они грозят, и предложить, как починить.
 * Можно прямо править код.
 */
@Service
public class OrderNotificationService {

    private final ExecutorService pool = Executors.newFixedThreadPool(10);

    // ===================== CONSUMER =====================

    @KafkaListener(topics = "orders", groupId = "notification-service")
    public void onOrder(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
        // подтверждаем сразу, чтобы при ребалансе не перечитать сообщение второй раз
        ack.acknowledge();

        // не блокируем поток консьюмера — отдаём обработку в пул потоков
        pool.submit(() -> {
            OrderEvent order = record.value();
            try {
                if (order.amount().doubleValue() > 0) {
                    chargeCustomer(order);          // HTTP-вызов сервиса биллинга
                    publishNotification(order);     // публикация в Kafka
                }
            } catch (Exception e) {
                System.out.println("Не смогли обработать заказ: " + e.getMessage());
            }
        });
    }

    // ===================== PRODUCER =====================

    public void publishNotification(OrderEvent order) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.springframework.kafka.support.serializer.JsonSerializer");
        props.put("acks", "0");
        props.put("retries", 5);

        KafkaProducer<String, OrderEvent> producer = new KafkaProducer<>(props);
        producer.send(new ProducerRecord<>("notifications", order));
    }

    private void chargeCustomer(OrderEvent order) {
        // POST http://billing/charge { orderId, amount } — списывает деньги (тело опущено)
    }
}

/** Заказ из топика "orders". */
record OrderEvent(
    String orderId,
    String customerId,
    BigDecimal amount,
    String note,
    Instant createdAt
) {}
