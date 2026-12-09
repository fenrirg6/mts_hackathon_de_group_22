-- так как кладем в raw, то данные лежат "как пришли" + журнал загрузок
-- файл выполняется мигратором в одной транзакции, поэтому begin/commit тут не нужны

-- журнал загрузок: одна строка = одна порция записей, попавшая в raw
-- по нему dag'и понимают, что файл (или его батч) уже загружен

CREATE TABLE ops.raw_loads (
	load_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	source_name text NOT NULL, -- network_kpi/network_events/network_infra
	file_name text NOT NULL, -- имя файла в data
	file_sha256 text NOT NULL, -- контрольная сумма содержимого файла
	row_from integer NOT NULL, -- номер первой записи батча
	row_count integer NOT NULL, -- сколько записей в батче
	dag_run_id text NOT NULL, -- какой запуск AF сделал загрузку.
	loaded_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT raw_loads_once UNIQUE (source_name, file_sha256, row_from) -- защищается от дублей или двойных запусков дагов
);

-- три raw таблички по источникам. типизация и проверки должны быть на слое cleaned

CREATE TABLE raw.network_kpi (
	load_id bigint NOT NULL REFERENCES ops.raw_loads (load_id),
	row_num integer NOT NULL, -- порядковый номер записи в исходном файле (с 1)
	raw_data jsonb NOT NULL, -- исходгая запись без изменений
	loaded_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (load_id, row_num)
);

CREATE TABLE raw.network_events (
	load_id bigint NOT NULL REFERENCES ops.raw_loads (load_id),
	row_num integer NOT NULL,
	raw_data jsonb NOT NULL,
	loaded_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (load_id, row_num)
);

DROP TABLE IF EXISTS raw.network_infrastracture;

CREATE TABLE raw.network_infrastructure ( -- ФИКС ПО ПРАВИЛАМ ГРАММАТИКИ ПО СРАВНЕНИЮ с МИГРАЦИЕЙ 002
	load_id bigint NOT NULL REFERENCES ops.raw_loads (load_id),
	row_num integer NOT NULL,
	raw_data jsonb NOT NULL,
	loaded_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (load_id, row_num)
);
