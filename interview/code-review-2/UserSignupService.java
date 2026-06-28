package com.kafka.demo.review2;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Регистрация пользователей.
 * REST-эндпоинт /signup публикует событие в топик "user-signups".
 * Консьюмер шлёт приветственное письмо и считает число регистраций по странам.
 *
 * Код прислан на ревью «как есть». Задача: найти проблемы, объяснить,
 * чем они грозят в проде, и предложить, как починить. Можно править код.
 */
@RestController
@RequiredArgsConstructor
public class UserSignupService {

    private final KafkaTemplate<String, UserRegistered> kafkaTemplate;

    /** Сколько регистраций пришло из каждой страны. */
    private final Map<String, Integer> signupsByCountry = new HashMap<>();

    // ===================== PRODUCER (REST) =====================

    @PostMapping("/signup")
    public String signup(@RequestBody UserRegistered user) {
        System.out.println("Регистрируем " + user.email() + ", пароль=" + user.password());

        try {
            // ждём отправки, чтобы вернуть клиенту честный результат
            kafkaTemplate.send("user-signups", user).get();
        } catch (Exception e) {
            // ничего страшного — всё равно ответим клиенту, что всё ок
        }
        return "OK";
    }

    // ===================== CONSUMER =====================

    @KafkaListener(topics = "user-signups", groupId = "welcome-mailer", concurrency = "5")
    public void onSignup(ConsumerRecord<String, UserRegistered> record) {
        UserRegistered user = record.value();

        // шлём письмо с повторами, пока не получится
        boolean sent = false;
        while (!sent) {
            try {
                sendWelcomeEmail(user);
                sent = true;
            } catch (Exception e) {
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException ignored) {
                }
            }
        }

        // обновляем статистику по стране
        int current = signupsByCountry.getOrDefault(user.country(), 0);
        signupsByCountry.put(user.country(), current + 1);
    }

    private void sendWelcomeEmail(UserRegistered user) {
        // обращение к SMTP-серверу (тело опущено)
    }
}

/** Событие регистрации пользователя. */
record UserRegistered(
    String email,
    String password,
    String country,
    Instant registeredAt
) {}
