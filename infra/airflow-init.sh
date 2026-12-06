#!/usr/bin/env bash
# shebang, выполняем через bash, поэтому бит исполнения не (chmod +x) нужен
# e = выйти при первой команде с ненулевым кодом возврата
# u = ошибка при обращении к незаданной переменной
# o pipefail = конвейер падает, если упала любая его часть 
set -euo pipefail
# создаем или обновляем служебные таблички AF в af_meta, адрес дергается из AIRFLOW__DATABASE__SQL_ALCHEMY_CONN в compose.yaml
airflow db migrate
# выгрузка списка пользователей
airflow users list --output json > /tmp/telecom-users.json
# питоновский однострочник на проверку админской учетки
# читаем json, если админа нет - создается учетная запись для входа
if ! python -c 'import json,sys; sys.exit(not any(u["username"]=="admin" for u in json.load(open("/tmp/telecom-users.json"))))'; then
  airflow users create --username admin --password admin_local --firstname Local --lastname Admin --role Admin --email admin@example.invalid
fi
