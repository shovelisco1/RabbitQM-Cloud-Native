package com.evaluacion2.service;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.stereotype.Service;

@Service
public class RabbitAdminService {

    private final AmqpAdmin admin;

    public RabbitAdminService(AmqpAdmin admin) {
        this.admin = admin;
    }

    public void crearCola(
            String nombre,
            boolean durable,
            boolean exclusiva,
            boolean autoDelete) {

        validarNombre(nombre, "cola");

        Queue cola = new Queue(
                nombre.trim(),
                durable,
                exclusiva,
                autoDelete
        );

        admin.declareQueue(cola);
    }

    public void eliminarCola(String nombre) {
        validarNombre(nombre, "cola");
        admin.deleteQueue(nombre.trim());
    }

    public void crearExchange(
            String nombre,
            String tipo,
            boolean durable,
            boolean autoDelete) {

        validarNombre(nombre, "exchange");

        if (tipo == null || tipo.isBlank()) {
            throw new IllegalArgumentException(
                    "El tipo de exchange es obligatorio"
            );
        }

        String nombreExchange = nombre.trim();

        var exchange = switch (tipo.trim().toLowerCase()) {
            case "direct" ->
                    new DirectExchange(
                            nombreExchange, durable, autoDelete
                    );

            case "topic" ->
                    new TopicExchange(
                            nombreExchange, durable, autoDelete
                    );

            case "fanout" ->
                    new FanoutExchange(
                            nombreExchange, durable, autoDelete
                    );

            default -> throw new IllegalArgumentException(
                    "Tipo inválido. Usa direct, topic o fanout"
            );
        };

        admin.declareExchange(exchange);
    }

    public void eliminarExchange(String nombre) {
        validarNombre(nombre, "exchange");
        admin.deleteExchange(nombre.trim());
    }

    public void crearBinding(
            String cola,
            String exchange,
            String routingKey) {

        validarNombre(cola, "cola");
        validarNombre(exchange, "exchange");

        Binding binding = new Binding(
                cola.trim(),
                Binding.DestinationType.QUEUE,
                exchange.trim(),
                routingKey == null ? "" : routingKey,
                null
        );

        admin.declareBinding(binding);
    }

    public void eliminarBinding(
            String cola,
            String exchange,
            String routingKey) {

        validarNombre(cola, "cola");
        validarNombre(exchange, "exchange");

        Binding binding = new Binding(
                cola.trim(),
                Binding.DestinationType.QUEUE,
                exchange.trim(),
                routingKey == null ? "" : routingKey,
                null
        );

        admin.removeBinding(binding);
    }

    private void validarNombre(String nombre, String recurso) {
        if (nombre == null || nombre.isBlank()) {
            throw new IllegalArgumentException(
                    "El nombre de " + recurso + " no puede estar vacío"
            );
        }

        if (nombre.trim().length() > 255) {
            throw new IllegalArgumentException(
                    "El nombre de " + recurso + " no puede superar 255 caracteres"
            );
        }
    }
}