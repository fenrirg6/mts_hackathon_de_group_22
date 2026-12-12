-- миграция пересоздает табличку с сетевой инфрой, так как она была неправильно названа
-- для корректности и атомарности -- сначала дроп, потом создание

DROP TABLE IF EXISTS raw.network_infrastracture;

CREATE TABLE IF NOT EXISTS raw.network_infrastructure ( -- ФИКС ПО ПРАВИЛАМ ГРАММАТИКИ ПО СРАВНЕНИЮ с МИГРАЦИЕЙ 002
	load_id bigint NOT NULL REFERENCES ops.raw_loads (load_id),
	row_num integer NOT NULL,
	raw_data jsonb NOT NULL,
	loaded_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (load_id, row_num)
);
