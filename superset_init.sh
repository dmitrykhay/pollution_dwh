#!/bin/bash
# Применяем миграции для базы Superset
superset db upgrade

# Создаем администратора BI (Логин: admin, Пароль: admin)
superset create-admin \
    --username admin \
    --firstname Superset \
    --lastname Admin \
    --email admin@superset.com \
    --password admin

# Конфигурируем роли безопасности
superset init

# Запускаем сам сервер Superset
gunicorn \
    --bind 0.0.0.0:8088 \
    --workers 2 \
    --timeout 60 \
    "superset.app:create_app()"