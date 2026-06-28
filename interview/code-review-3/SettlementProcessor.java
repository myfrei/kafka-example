package com.kafka.demo.review3;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.RestTemplate;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * "Exactly-once" обработка платежей.
 * Читаем payments, резервируем товар на складе (БД), зовём антифрод
 * и публикуем отгрузку в топик "shipments".
 *
 * Команда утверждает, что обработка строго exactly-once: дубль платежа не приведёт
 * ни к двойному списанию склада, ни к двойной отгрузке.
 *
 * Код прислан на ревью. Проверьте это утверждение и найдите проблемы
 * (в коде И в application.yml). Можно править код.
 */
@Service
@RequiredArgsConstructor
public class SettlementProcessor {

    private final KafkaTemplate<String, Shipment> kafkaTemplate;
    private final JdbcTemplate jdbc;
    private final RestTemplate http = new RestTemplate();

    @Transactional
    @KafkaListener(topics = "payments", groupId = "settlement")
    public void onPayment(ConsumerRecord<String, Payment> record, Acknowledgment ack) {
        Payment p = record.value();

        // 1) уже обрабатывали этот платёж?
        Integer seen = jdbc.queryForObject(
            "SELECT COUNT(*) FROM processed_payments WHERE payment_id = ?",
            Integer.class, p.paymentId());
        if (seen != null && seen > 0) {
            ack.acknowledge();
            return;
        }

        // 2) резервируем товар на складе
        jdbc.update("UPDATE inventory SET qty = qty - ? WHERE sku = ?", p.qty(), p.sku());

        // 3) проверка в антифроде
        http.postForObject("http://fraud-service/check", p, Void.class);

        // 4) публикуем отгрузку
        kafkaTemplate.send("shipments",
            new Shipment(p.paymentId(), p.sku(), p.qty(), Instant.now()));

        // 5) помечаем платёж обработанным и коммитим оффсет
        jdbc.update("INSERT INTO processed_payments(payment_id) VALUES (?)", p.paymentId());
        ack.acknowledge();
    }
}

/** Платёж из топика "payments". */
record Payment(String paymentId, String sku, int qty, BigDecimal amount, Instant at) {}

/** Отгрузка в топик "shipments". */
record Shipment(String paymentId, String sku, int qty, Instant at) {}
