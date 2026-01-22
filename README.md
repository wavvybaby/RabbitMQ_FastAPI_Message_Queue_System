# **FastAPI и RabbitMQ: Обработка сообщений с помощью очередей**

## Задание:

1) Написать FastAPI-приложение (producer), которое принимает данные по HTTP и отправляет сообщение в очередь RabbitMQ.
2) Написать consumer, который читает сообщения из очереди RabbitMQ и выводит их на экран (stdout).


## Запуск проекта

1. Клонировать репозиторий
```
git clone https://github.com/wavvybaby/RabbitMQ_FastAPI_Message_Queue_System
cd RabbitMQ_FastAPI_Message_Queue_System
```

2. Установка зависимостей

```
pip install -r requirements.txt
```

3. Запуск RabbitMQ

```
# Через Docker
docker run -d --name rabbitmq -p 15672:5672 -p 15673:15672 rabbitmq:3-management

# Или через Docker Compose
docker-compose up -d
```

4. Настройка окружения

```
# RabbitMQ connection
RABBITMQ_URL=amqp://guest:guest@localhost:15672//

# Queue names
QUEUE_NAME=my_queue
RU_QUEUE_NAME=ru_queue
```

5. Запуск 

```
uvicorn producer:producer_app --reload --host 0.0.0.0 --port 8000
# Основная очередь
python consumer.py

# Русская очередь
python consumer_ru.py
```

### Проверка работы

```
curl -X POST http://localhost:8000/publish \
  -H "Content-Type: application/json" \
  -d '{"message": "Hello World!"}'
```
