#!/usr/bin/env bash
# shebang, выполняем через bash, поэтому бит исполнения не (chmod +x) нужен
# e = выйти при первой команде с ненулевым кодом возврата
# u = ошибка при обращении к незаданной переменной
# o pipefail = конвейер падает, если упала любая его часть 
set -euo pipefail

# побайтовая локаль - одинаковый порядок сортировки файлов на любой машине,
# и [a-z] в проверке имени означает только латиницу ASCII
export LC_ALL=C

# Создать журнал миграций, если его еще нет (IF NOT EXISTS == безопасно)
# -X: не читать ~/.psqlrc, чтобы личные настройки не меняли поведение
# ON_ERROR_STOP=1 - при ошибке SQL psql завершается с ненулевым кодом, и set -e
# останавливает скрипт, хост, пользователь, пароль и БД берутся из переменных PG*
psql -X -v ON_ERROR_STOP=1 -c 'CREATE SCHEMA IF NOT EXISTS ops; CREATE TABLE IF NOT EXISTS ops.schema_migrations (filename text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now());'

# шаблон раскрывается в список файлов, отсортированный по имени - 001_, 002_, и тд
for path in /migrations/*.sql; do
  # отрезать все до последнего / включительно: /migrations/001_layers.sql -> 001_layers.sql
  name=${path##*/}

  # имя обязано быть вида NNN_name.sql: три цифры, _, строчная латиница/цифры/_
  # Иначе пишем в stderr и выходим. проверка делает безопасной подстановку
  # $name в SQL ниже: кавычка или пробел в имени сюда не пройдут
  [[ $name =~ ^[0-9]{3}_[a-z0-9_]+\.sql$ ]] || { echo "Bad migration name: $name" >&2; exit 1; }

  # SHA-256 содержимого файла. sha256sum печатает "хеш  путь", cut берет первое поле
  hash=$(sha256sum "$path" | cut -d' ' -f1)

  # хеш, записанный при прошлом применении. -A и -t вывод без рамок и заголовков,
  # то есть либо голое значение, либо пустая строка, если файл пока не применялся
  prev=$(psql -XAt -v ON_ERROR_STOP=1 -c "SELECT sha256 FROM ops.schema_migrations WHERE filename='$name'")

  # запись есть == миграция уже применена
  if [[ -n $prev ]]; then
    # файл изменили после применения: останавливаемся, иначе у нас
    # разойдутся схемы. исправления оформляются новой миграцией
    [[ $prev == "$hash" ]] || { echo "Applied migration changed: $name" >&2; exit 1; }
    # хеш совпал: пропускаем и переходим к следующему файлу
    echo "skip $name"; continue
  fi

  echo "apply $name"
  # -1: обернуть файл (-f) и запись в журнал (-c) в ОДНУ транзакцию
  # упала миграция -> откат всего, записи в журнале нет, следующий запуск повторит ее
  psql -X -1 -v ON_ERROR_STOP=1 -f "$path" -c "INSERT INTO ops.schema_migrations(filename,sha256) VALUES ('$name','$hash')"
done
