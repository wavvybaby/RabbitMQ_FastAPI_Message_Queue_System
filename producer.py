from __future__ import annotations

import os
import asyncio
from typing import Dict, Optional

from dotenv import load_dotenv
import aio_pika
from aio_pika import connect_robust, Message, DeliveryMode
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

# Общие модели/настройки

class PublishRequest(BaseModel):
    """Модель входных данных для producer-сервиса."""
    message: str

# Producer (FastAPI)

producer_app = FastAPI(title="Producer API")

def load_config() -> Dict[str, str]:
    """
    Загружает конфигурацию приложения из переменных окружения.
    """
    # Загружаем переменные окружения из .env файла
    load_dotenv()
    
    # Читаем конфигурацию
    rabbitmq_url = os.getenv(
        "RABBITMQ_URL", 
        "amqp://guest:guest@localhost:15672//"
    )
    queue_name = os.getenv("QUEUE_NAME")
    ru_queue_name = os.getenv("RU_QUEUE_NAME")
    
    # Проверяем обязательные параметры
    if not queue_name:
        raise ValueError
    
    return {
        "rabbitmq_url": rabbitmq_url,
        "queue_name": queue_name,
        "ru_queue_name" : ru_queue_name
    }


async def connect_rabbitmq(rabbitmq_url: str):
    """
    Задача:
        Установить асинхронное подключение к RabbitMQ.
    """
    try:
        connection = await connect_robust(rabbitmq_url)
        return connection
    except Exception as e:
        print(f"Не удалось подключиться к RabbitMQ: {e}")
        raise


async def ensure_queue(connection, queue_name: str):
    """
    Создает канал и объявляет очередь.
    """
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(
            queue_name,
            durable=True
        )
        print(f"Очередь '{queue_name}' объявлена")
        return channel, queue
    except Exception as e:
        print(f"Не удаловь объявить очередь: {e}")
        raise


async def publish_message(channel, queue_name: str, payload: str) -> None:
    """
    Отправляет сообщение в очередь RabbitMQ.
    """
    try:
        # Создаем сообщение
        message = Message(
            body=payload.encode('utf-8'),
            delivery_mode=DeliveryMode.PERSISTENT
        )
        
        # Публикуем сообщение в default exchange
        await channel.default_exchange.publish(
            message,
            routing_key=queue_name
        )
        print(f"Сообщение направлено в очередь '{queue_name}': {payload[:50]}...")
    except Exception as e:
        print(f"Не удалось направить сообщение: {e}")
        raise


@producer_app.on_event("startup")
async def on_startup() -> None:
    """
    Подготовка подключения к RabbitMQ при старте FastAPI-приложения.
    """
    try:
        # Загружаем конфигурацию
        config = load_config()
        
        # Сохраняем конфигурацию в state приложения
        producer_app.state.config = config
        
        # Подключаемся к RabbitMQ
        connection = await connect_rabbitmq(config["rabbitmq_url"])
        
        # Создаем очереди и каналы
        channel1, queue1 = await ensure_queue(connection, config["queue_name"])
        channel2, queue2 = await ensure_queue(connection, config["ru_queue_name"])
        
        # Сохраняем ресурсы в state приложения
        producer_app.state.connection = connection
        producer_app.state.channel = channel1
        producer_app.state.config = config
        producer_app.state.queue = queue1
        
        print("Продюсер успешно запущен!")
    except Exception as e:
        print(f"Не удалось запустить продюсер: {e}")
        raise


@producer_app.on_event("shutdown")
async def on_shutdown() -> None:
    """
    Корректно закрываем подключение к RabbitMQ при остановке приложения.
    """
    connection = getattr(producer_app.state, "connection", None)
    
    if connection and not connection.is_closed:
        try:
            await connection.close()
            print("Подключение к RabbitMQ завершено.")
        except Exception as e:
            print(f"Ошибка завершения подключения к RabbitMQ: {e}")
    

@producer_app.post("/publish")
async def publish_endpoint(req: PublishRequest):
    """
    Реализация HTTP-эндпоинта, который отправляет сообщение в RabbitMQ.
    """
    # Валидация сообщения
    if not req.message or req.message.strip() == "":
        raise HTTPException(
            status_code=400,
            detail="Сообщение не может быть пустым."
        )
    try:
        # Получаем ресурсы из state приложения
        channel = producer_app.state.channel
        config = producer_app.state.config
        queue_name = producer_app.state.config["queue_name"]
        
        # Отправляем сообщение
        await publish_message(channel, queue_name, req.message)
        
        return {
            "status": "ok",
            "sent": req.message,
            "queue": queue_name
        }
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Не удалось опубликовать сообщение: {str(e)}"
        )


# Для запуска сервера:
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(producer_app, host="0.0.0.0", port=8000)