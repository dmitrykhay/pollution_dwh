import os
import io
import glob
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine, text
from airflow import DAG
from airflow.operators.python import PythonOperator

# --- НАСТРОЙКИ ПОДКЛЮЧЕНИЯ ВНУТРИ DOCKER ---
DB_USER = "airflow"
DB_PASSWORD = "airflow"
DB_HOST = "postgres"
DB_PORT = "5432"
DB_NAME = "airflow"

SOURCE_FOLDER = "/opt/airflow/dags/raw_data"
OUTPUT_FOLDER = "/opt/airflow/dags/dwh"

def get_engine():
    return create_engine(f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}")

def psql_insert_copy(table, conn, keys, data_iter):
    """Сверхбыстрый метод вставки данных через встроенный механизм COPY."""
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        string_buffer = io.StringIO()
        writer = pd.DataFrame(data_iter, columns=keys)
        writer.to_csv(string_buffer, index=False, header=False, sep='\t', na_rep='\\N')
        string_buffer.seek(0)
        # Просто передаем имя таблицы, так как схема будет задана через search_path сессии
        cur.copy_from(string_buffer, table.name, columns=keys, sep='\t', null='\\N')

# =====================================================================
# ЗАДАЧА 1: ИНИЦИАЛИЗАЦИЯ СТРУКТУРЫ, СХЕМ И ВИТРИН БД
# =====================================================================
def init_database_schema():
    engine = get_engine()
    ddl_query = """
    -- Создание изолированных схем для слоев DWH
    CREATE SCHEMA IF NOT EXISTS stg;
    CREATE SCHEMA IF NOT EXISTS dds;

    -- ==========================================
    -- 1. ПОСТОЯННЫЙ СТЕЙДЖ СЛОЙ (СХЕМА STG)
    -- ==========================================
    CREATE TABLE IF NOT EXISTS stg.load_indicators (
        indicator_code TEXT, indicator_name TEXT, indicator_section TEXT, indicator_unit TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_pollutants (
        pollutant_code TEXT, pollutant_name TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_objects (
        object_oktmo TEXT, object_name TEXT, object_level TEXT, region_name TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_companies (
        respondent_type TEXT, okved TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_calendar (
        year INT
    );
    CREATE TABLE IF NOT EXISTS stg.load_pollution_facts_raw (
        indicator_code TEXT, pollutant_code TEXT, object_oktmo TEXT,
        respondent_type TEXT, okved TEXT, year INT, indicator_value NUMERIC(15,4)
    );

    -- ==========================================
    -- 2. СЛОЙ ДЕТАЛЬНЫХ ДАННЫХ (СХЕМА DDS)
    -- ==========================================
    CREATE TABLE IF NOT EXISTS dds.d_objects (
        object_key SERIAL PRIMARY KEY, object_name TEXT, object_level TEXT, object_oktmo TEXT UNIQUE, region_name TEXT
    );
    CREATE TABLE IF NOT EXISTS dds.d_indicators (
        indicator_key SERIAL PRIMARY KEY, indicator_code TEXT UNIQUE, indicator_name TEXT, indicator_section TEXT, indicator_unit TEXT
    );
    CREATE TABLE IF NOT EXISTS dds.d_pollutants (
        pollutant_key SERIAL PRIMARY KEY, pollutant_code TEXT UNIQUE, pollutant_name TEXT
    );
    CREATE TABLE IF NOT EXISTS dds.d_companies (
        company_key SERIAL PRIMARY KEY, respondent_type TEXT, okved TEXT, UNIQUE (respondent_type, okved)
    );
    CREATE TABLE IF NOT EXISTS dds.d_calendar (
        calendar_key SERIAL PRIMARY KEY, year INT UNIQUE
    );
    
    -- Секционированная таблица фактов
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts (
        fact_id BIGSERIAL, object_key INT, indicator_key INT, pollutant_key INT,
        company_key INT, calendar_key INT, indicator_value NUMERIC(15, 4), year INT NOT NULL,
        PRIMARY KEY (fact_id, year)
    ) PARTITION BY LIST (year);

    -- Партиции фактов
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts_2019 PARTITION OF dds.f_pollution_facts FOR VALUES IN (2019);
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts_2020 PARTITION OF dds.f_pollution_facts FOR VALUES IN (2020);
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts_2021 PARTITION OF dds.f_pollution_facts FOR VALUES IN (2021);
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts_2022 PARTITION OF dds.f_pollution_facts FOR VALUES IN (2022);
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts_2023 PARTITION OF dds.f_pollution_facts FOR VALUES IN (2023);
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts_2024 PARTITION OF dds.f_pollution_facts FOR VALUES IN (2024);
    CREATE TABLE IF NOT EXISTS dds.f_pollution_facts_default PARTITION OF dds.f_pollution_facts DEFAULT;

    -- Внешние ключи в DDS
    DO $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_f_p_objects') THEN
            ALTER TABLE dds.f_pollution_facts ADD CONSTRAINT fk_f_p_objects FOREIGN KEY (object_key) REFERENCES dds.d_objects(object_key);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_f_p_indicators') THEN
            ALTER TABLE dds.f_pollution_facts ADD CONSTRAINT fk_f_p_indicators FOREIGN KEY (indicator_key) REFERENCES dds.d_indicators(indicator_key);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_f_p_pollutants') THEN
            ALTER TABLE dds.f_pollution_facts ADD CONSTRAINT fk_f_p_pollutants FOREIGN KEY (pollutant_key) REFERENCES dds.d_pollutants(pollutant_key);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_f_p_companies') THEN
            ALTER TABLE dds.f_pollution_facts ADD CONSTRAINT fk_f_p_companies FOREIGN KEY (company_key) REFERENCES dds.d_companies(company_key);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_f_p_calendar') THEN
            ALTER TABLE dds.f_pollution_facts ADD CONSTRAINT fk_f_p_calendar FOREIGN KEY (calendar_key) REFERENCES dds.d_calendar(calendar_key);
        END IF;
    END $$;

    -- Инициализация аналитической витрины (переведена на схему dds)
    CREATE MATERIALIZED VIEW IF NOT EXISTS dds.dm_regional_pollution_annual AS
    SELECT 
        cal.year AS reporting_year,
        CASE WHEN obj.region_name = 'CD' THEN 'Неприменимо (РФ в целом / ФО)' ELSE obj.region_name END AS region_analytics,
        obj.object_name, obj.object_level, ind.indicator_name, ind.indicator_unit,
        CASE 
            WHEN pol.pollutant_code = 'CD' THEN 'Группа веществ (Всего/Прочие)'
            WHEN pol.pollutant_code = 'ND' THEN 'Нет информации (Ошибка источника)'
            ELSE pol.pollutant_name 
        END AS pollutant_analytics,
        comp.respondent_type,
        SUM(f.indicator_value) AS total_pollution_volume,
        AVG(f.indicator_value) AS average_pollution_value,
        COUNT(f.fact_id) AS measurements_count
    FROM dds.f_pollution_facts f
    JOIN dds.d_objects obj ON f.object_key = obj.object_key
    JOIN dds.d_indicators ind ON f.indicator_key = ind.indicator_key
    JOIN dds.d_pollutants pol ON f.pollutant_key = pol.pollutant_key
    JOIN dds.d_companies comp ON f.company_key = comp.company_key
    JOIN dds.d_calendar cal ON f.calendar_key = cal.calendar_key
    GROUP BY cal.year, obj.region_name, obj.object_name, obj.object_level, 
             ind.indicator_name, ind.indicator_unit, pol.pollutant_code, pol.pollutant_name, comp.respondent_type
    WITH DATA;

    DROP INDEX IF EXISTS dds.idx_dm_pollution_unique_key;
    """
    print("Развертывание схем stg и dds...")
    with engine.begin() as conn:
        conn.execute(text(ddl_query))

# =====================================================================
# ЗАДАЧА 2: ЧТЕНИЕ, БИЗНЕС-ОЧИСТКА И ТРАНСФОРМАЦИЯ
# =====================================================================
def run_multi_file_transform():
    print("=== Старт трансформации файлов в потоковом режиме ===")
    os.makedirs(OUTPUT_FOLDER, exist_ok=True)
    os.makedirs(SOURCE_FOLDER, exist_ok=True)
    
    file_pattern = os.path.join(SOURCE_FOLDER, "*.*")
    all_files = [f for f in glob.glob(file_pattern) if f.lower().endswith((".csv", ".xlsx", ".xls"))]
    if not all_files:
        raise FileNotFoundError(f"Положите ваши файлы данных 2-ТП в папку: '{SOURCE_FOLDER}'")
        
    # Пути к результирующим файлам
    facts_path = os.path.join(OUTPUT_FOLDER, "stg_pollution_facts_raw.csv")
    
    # Словари для сбора уникальных значений справочников на лету
    set_indicators = set()
    set_pollutants = set()
    set_objects = set()
    set_companies = set()
    set_years = set()
    
    # Ключевые слова для бизнес-логики очистки
    fo_keywords = ['федеральный округ', 'российская федерация', 'рф в целом']
    aggregate_pols = ['всего', 'прочие', 'другие специфические вещества', 'нет в справочнике веществ']
    cd_objects = ['прочие', 'режимный объект']
    
    first_chunk = True
    critical_cols = ["indicator_code", "pollutant_code", "object_oktmo", "year", "indicator_value"]
    f_cols = ["indicator_code", "pollutant_code", "object_oktmo", "respondent_type", "okved", "year", "indicator_value"]

    for file_path in all_files:
        filename = os.path.basename(file_path)
        print(f"Начало потоковой обработки файла: {filename}")
        
        # Читаем CSV чанками по 100 000 строк для экономии RAM
        # Для xlsx/xls чанки не поддерживаются штатными средствами, но ваши файлы судя по логам — .csv
        chunk_iter = pd.read_csv(
            file_path, 
            sep=None, # Автоопределение разделителя
            engine='python',
            dtype={'object_oktmo': str, 'pollutant_code': str, 'indicator_code': str},
            encoding='utf-8', 
            chunksize=100000
        )
        
        for chunk in chunk_iter:
            chunk.columns = [col.lower().strip() for col in chunk.columns]
            
            # Проверка колонок только на первом чанке
            missing_cols = [col for col in critical_cols if col not in chunk.columns]
            if missing_cols:
                raise KeyError(f"В файле {filename} отсутствуют колонки {missing_cols}")
            
            # Очистка типов данных
            chunk['indicator_value'] = pd.to_numeric(chunk['indicator_value'], errors='coerce')
            chunk['pollutant_code'] = chunk['pollutant_code'].astype(str).str.strip()
            chunk['region_name'] = chunk['region_name'].astype(str).str.strip().fillna('')
            chunk['object_name'] = chunk['object_name'].astype(str).str.strip().fillna('')
            chunk['object_oktmo'] = chunk['object_oktmo'].astype(str).str.strip()
            chunk['pollutant_name'] = chunk['pollutant_name'].astype(str).str.strip().fillna('')
            
            # Применение бизнес-правил очистки (через .loc с квадратными скобками!)
            chunk.loc[chunk['indicator_value'] == 9999999999, 'indicator_value'] = None
            chunk.loc[chunk['pollutant_code'].isin(['ND', '9999', '99999']), 'pollutant_code'] = 'ND'
            
            is_agg_pol = chunk['pollutant_name'].str.lower().isin(aggregate_pols)
            chunk.loc[is_agg_pol, 'pollutant_code'] = 'CD'
            
            is_fo_or_rf = chunk['region_name'].str.lower().apply(lambda x: any(kw in x for kw in fo_keywords))
            chunk.loc[is_fo_or_rf, 'region_name'] = 'CD'
            
            is_cd_obj = chunk['object_name'].str.lower().isin(cd_objects)
            chunk.loc[is_cd_obj, 'object_oktmo'] = 'CD'
            
            # Удаляем строки с пустыми критическими бизнес-ключами
            critical_keys = ["indicator_code", "pollutant_code", "object_oktmo", "year"]
            chunk_clean = chunk.dropna(subset=critical_keys).copy()
            chunk_clean = chunk_clean[(chunk_clean["indicator_value"] >= 0) | (chunk_clean["indicator_value"].isna())]
            chunk_clean['year'] = chunk_clean['year'].astype(int)
            
            if chunk_clean.empty:
                continue
                
            # Наполнение уникальных значений для будущих справочников в памяти
            for row in chunk_clean[["indicator_code", "indicator_name", "indicator_section", "indicator_unit"]].drop_duplicates().itertuples(index=False):
                set_indicators.add(row)
            for row in chunk_clean[["pollutant_code", "pollutant_name"]].drop_duplicates().itertuples(index=False):
                set_pollutants.add(row)
            for row in chunk_clean[["object_oktmo", "object_name", "object_level", "region_name"]].drop_duplicates().itertuples(index=False):
                set_objects.add(row)
            for row in chunk_clean[["respondent_type", "okved"]].drop_duplicates().itertuples(index=False):
                set_companies.add(row)
            for y in chunk_clean["year"].unique():
                set_years.add(int(y))
                
            # Инкрементальное дозаписывание фактов напрямую в итоговый CSV-файл
            if first_chunk:
                chunk_clean[f_cols].to_csv(facts_path, index=False, mode='w')
                first_chunk = False
            else:
                chunk_clean[f_cols].to_csv(facts_path, index=False, mode='a', header=False)

        print(f"Потоковая обработка файла {filename} полностью завершена.")

    # После обработки всех чанков — выгружаем уникальные справочники
    pd.DataFrame(list(set_indicators), columns=["indicator_code", "indicator_name", "indicator_section", "indicator_unit"]).to_csv(os.path.join(OUTPUT_FOLDER, "stg_indicators.csv"), index=False)
    pd.DataFrame(list(set_pollutants), columns=["pollutant_code", "pollutant_name"]).to_csv(os.path.join(OUTPUT_FOLDER, "stg_pollutants.csv"), index=False)
    pd.DataFrame(list(set_objects), columns=["object_oktmo", "object_name", "object_level", "region_name"]).to_csv(os.path.join(OUTPUT_FOLDER, "stg_objects.csv"), index=False)
    pd.DataFrame(list(set_companies), columns=["respondent_type", "okved"]).to_csv(os.path.join(OUTPUT_FOLDER, "stg_companies.csv"), index=False)
    pd.DataFrame(sorted(list(set_years)), columns=["year"]).to_csv(os.path.join(OUTPUT_FOLDER, "stg_calendar.csv"), index=False)
    
    print("Локальная подготовка для STG слоя завершена. Все файлы чанками сохранены на диск.")

# =====================================================================
# ЗАДАЧА 3: ЗАГРУЗКА ДАННЫХ В STG СЛОЙ БАЗЫ ДАННЫХ
# =====================================================================
def load_files_to_stg_layer():
    """Очищает стейджинг-таблицы и производит прямую скоростную заливку."""
    engine = get_engine()
    stg_tables = {
        "stg_indicators": "load_indicators",
        "stg_pollutants": "load_pollutants",
        "stg_objects": "load_objects",
        "stg_companies": "load_companies",
        "stg_calendar": "load_calendar",
        "stg_pollution_facts_raw": "load_pollution_facts_raw"
    }
    
    init_stg_query = """
    CREATE SCHEMA IF NOT EXISTS stg;
    CREATE TABLE IF NOT EXISTS stg.load_indicators (
        indicator_code TEXT, indicator_name TEXT, indicator_section TEXT, indicator_unit TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_pollutants (
        pollutant_code TEXT, pollutant_name TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_objects (
        object_oktmo TEXT, object_name TEXT, object_level TEXT, region_name TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_companies (
        respondent_type TEXT, okved TEXT
    );
    CREATE TABLE IF NOT EXISTS stg.load_calendar (
        year INT
    );
    CREATE TABLE IF NOT EXISTS stg.load_pollution_facts_raw (
        indicator_code TEXT, pollutant_code TEXT, object_oktmo TEXT,
        respondent_type TEXT, okved TEXT, year INT, indicator_value NUMERIC(15,4)
    );
    """
    
    # Шаг 1: Гарантируем создание структуры
    print("Проверка и принудительное создание структуры схемы STG...")
    with engine.begin() as conn:
        conn.execute(text(init_stg_query))
    print("Структура схемы STG успешно создана и зафиксирована в БД.")
        
    # Шаг 2: Поочередная очистка и заливка данных
    for file_prefix, db_table in stg_tables.items():
        file_path = os.path.join(OUTPUT_FOLDER, f"{file_prefix}.csv")
        if os.path.exists(file_path):
            
            with engine.begin() as conn:
                conn.execute(text(f"TRUNCATE TABLE stg.{db_table};"))
            
            df = pd.read_csv(file_path)
            
            if db_table == "load_calendar" and not df.empty:
                df['year'] = pd.to_numeric(df['year'], errors='coerce').fillna(0).astype(int)
            
            # Открываем соединение и явно указываем рабочий search_path для текущей сессии
            with engine.connect() as conn:
                with conn.begin():
                    conn.execute(text("SET search_path TO stg, public;"))
                    df.to_sql(
                        name=db_table, 
                        con=conn, # Передаем коннект с установленным search_path вместо engine
                        if_exists='append', 
                        index=False, 
                        method=psql_insert_copy
                    )
            print(f"Сырые данные загружены в стейдж таблицу: stg.{db_table} (Строк: {len(df)})")

# =====================================================================
# ЗАДАЧА 4: ПЕРЕНОС ИЗ STG В DDS СПРАВОЧНИКИ (UPSERT НА СЕРВЕРЕ)
# =====================================================================
def merge_stg_to_dds_dimensions():
    engine = get_engine()
    
    # Маппинг: (Таблица STG -> Целевая таблица DDS + стратегия On Conflict)
    dims_pipeline = [
        {"stg": "load_indicators", "dds": "d_indicators", "cols": ["indicator_code", "indicator_name", "indicator_section", "indicator_unit"], "conflict": "(indicator_code) DO NOTHING"},
        {"stg": "load_pollutants", "dds": "d_pollutants", "cols": ["pollutant_code", "pollutant_name"], "conflict": "(pollutant_code) DO NOTHING"},
        {"stg": "load_objects", "dds": "d_objects", "cols": ["object_oktmo", "object_name", "object_level", "region_name"], "conflict": "(object_oktmo) DO NOTHING"},
        {"stg": "load_companies", "dds": "d_companies", "cols": ["respondent_type", "okved"], "conflict": "(respondent_type, okved) DO NOTHING"},
        {"stg": "load_calendar", "dds": "d_calendar", "cols": ["year"], "conflict": "(year) DO NOTHING"}
    ]
    
    with engine.begin() as conn:
        for pipe in dims_pipeline:
            # ИСПРАВЛЕНИЕ: здесь должны быть квадратные скобки pipe["cols"]
            columns_str = ", ".join(pipe["cols"])
            merge_query = f"""
                INSERT INTO dds.{pipe['dds']} ({columns_str})
                SELECT {columns_str} FROM stg.{pipe['stg']}
                ON CONFLICT {pipe['conflict']};
            """
            conn.execute(text(merge_query))
            print(f"Справочник dds.{pipe['dds']} успешно синхронизирован из STG.")

#=====================================================================
# ЗАДАЧА 5: ЗАГРУЗКА ФАКТОВ С МAППИНГОМ СУРРОГАТНЫХ КЛЮЧЕЙ
# =====================================================================
def load_facts_to_dds():
    engine = get_engine()
    
    # Исключаем дублирование фактов: удаляем старые факты по годам, которые сейчас загружаются в STG
    delete_query = """
        DELETE FROM dds.f_pollution_facts 
        WHERE year IN (SELECT DISTINCT year FROM stg.load_pollution_facts_raw);
    """
    
    # ИСПРАВЛЕННЫЙ SQL: Все пробелы между ключевыми словами восстановлены
    insert_query = """
        INSERT INTO dds.f_pollution_facts (
            object_key, indicator_key, pollutant_key, company_key, calendar_key, indicator_value, year
        )
        SELECT 
            obj.object_key, 
            ind.indicator_key, 
            pol.pollutant_key, 
            comp.company_key, 
            cal.calendar_key, 
            t.indicator_value, 
            t.year
        FROM stg.load_pollution_facts_raw t
        JOIN dds.d_objects obj ON t.object_oktmo = obj.object_oktmo
        JOIN dds.d_indicators ind ON t.indicator_code = ind.indicator_code
        JOIN dds.d_pollutants pol ON t.pollutant_code = pol.pollutant_code
        JOIN dds.d_companies comp ON COALESCE(t.respondent_type, '') = COALESCE(comp.respondent_type, '') 
                                 AND COALESCE(t.okved, '') = COALESCE(comp.okved, '')
        JOIN dds.d_calendar cal ON t.year = cal.year;
    """
    with engine.begin() as conn:
        print("Удаление старых фактов за обновляемые периоды из DDS...")
        conn.execute(text(delete_query))
        print("Маппинг суррогатных ключей и загрузка новых фактов в DDS...")
        conn.execute(text(insert_query))
        print("Факты успешно загружены.")

# =====================================================================
# ЗАДАЧА 6: ОБНОВЛЕНИЕ ДАННЫХ В АНАЛИТИЧЕСКОЙ ВИТРИНЕ
# =====================================================================
def refresh_analytics_data_mart():
    engine = get_engine()
    query = "REFRESH MATERIALIZED VIEW dds.dm_regional_pollution_annual;"
    with engine.begin() as conn:
        conn.execute(text(query))
    print("Витрина dds.dm_regional_pollution_annual полностью актуализирована.")

# =====================================================================
# НАСТРОЙКИ AIRFLOW DAG
# =====================================================================
with DAG(
    dag_id='pollution_dwh_with_staging_layer_v3',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['pollution', 'production', 'dwh', 'staging']
    ) as dag:
        task_init_db = PythonOperator(task_id='init_database_schema', python_callable=init_database_schema)
        task_transform = PythonOperator(task_id='run_multi_file_transform', python_callable=run_multi_file_transform)
        task_load_to_stg = PythonOperator(task_id='load_files_to_stg_layer', python_callable=load_files_to_stg_layer)
        task_merge_dims = PythonOperator(task_id='merge_stg_to_dds_dimensions', python_callable=merge_stg_to_dds_dimensions)
        task_load_facts = PythonOperator(task_id='load_facts_to_dds', python_callable=load_facts_to_dds)
        task_refresh_mart = PythonOperator(task_id='refresh_analytics_data_mart', python_callable=refresh_analytics_data_mart)

# Очередь запуска (Data Pipeline)
task_init_db >> task_transform >> task_load_to_stg >> task_merge_dims >> task_load_facts >> task_refresh_mart
