#  базовые либы
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark import StorageLevel
from typing import Dict, Union, List, Any, Optional
import os
import time
from datetime import datetime
import re
import logging
import pandas as pd
import itertools
from dateutil.relativedelta import relativedelta

# необходимо для распаковки полученных сертификатов
def unpack_creds():
    # импорт нужны либ
    import zipfile
    #функция
    archive_name = 'creds.zip'
base_path = os.getcwd() 
    target_dir = os.path.join(base_path, 'utils')
if not os.path.exists(archive_name):
print(f"Архив {archive_name} не найден в корневой папке")
    else:
with zipfile.ZipFile(archive_name, 'r') as zip_ref:
# Получаем список всех файлов в архиве
            all_files = zip_ref.namelist()
for file in all_files:
# Проверяем, это наш конфиг или файл из папки cert
                if file == 'creds.yaml' or file.startswith('cert/'):
zip_ref.extract(file, target_dir)
print(f"Извлечено: {file} -> {target_dir}/{file}")

# функция для автоматического определения разделителя в файде по сэмплу
def get_safe_delimiter(file_path, encoding):
# импорт нужны либ
    import clevercsv
    #функция
    try:
with open(file_path, 'r', encoding=encoding, errors='replace') as f:
# Читаем первые 5-10 строк (этого достаточно для структуры)
            lines = [f.readline() for _ in range(10)]
sample = "".join(lines)

            if not sample.strip():
               return ','
            
            # Считаем, сколько раз популярные разделители встречаются в файле
            delimiters_to_check = [',', ';', '\t', '|']
found_any = False
for d in delimiters_to_check:
     # Если разделитель встречается хотя бы столько же раз, сколько строк, 
                # значит это действительно таблица с несколькими колонками
                if sample.count(d) >= len(lines) - 1:
found_any = True
                    break
            
            # Если в файле нет регулярных разделителей, это файл с 1 колонкой
            # Возвращаем стандартную запятую и не путаем Polars
            if not found_any:
return ','

            # Если разделители есть, отдаем CleverCSV
            dialect = clevercsv.Sniffer().sniff(sample)
            res = dialect.delimiter
            return res if (res and len(res) == 1) else ','
            
    except Exception:
        return ','

# функция для обнаружения битых строк в CSV файлах
def find_corrupted_line(file_path, encoding='utf-8', chunk_size=10000):
    #функция
    if not os.path.exists(file_path):
        print("Файл не найден")
        return
    print(f"Поиск ошибок в {file_path} (кодировка: {encoding})...")
    line_number = 0
    with open(file_path, 'rb') as f: # открываем в бинарном режиме для точности
        while True:
            # запоминаем позицию начала чанка
            start_pos = f.tell()
            lines = []
            # читаем чанк из N строк
            for _ in range(chunk_size):
                line = f.readline()
                if not line:
                    break
                lines.append(line)
            if not lines:
                break # конец файла
            try:
                # пытаемся декодировать весь чанк разом
                b''.join(lines).decode(encoding)
                line_number += len(lines)
            except UnicodeDecodeError:
                # если чанк упал, переходим к поиску конкретной строки
                print(f"Найдена ошибка в диапазоне строк {line_number} - {line_number + len(lines)}")
                for i, raw_line in enumerate(lines):
                    current_line_idx = line_number + i + 1
                    try:
                         raw_line.decode(encoding)
                    except UnicodeDecodeError as e:
                         print(f"Обнаружена ошибка:")
                         print(f"строка №: {current_line_idx}")
                         print(f"позиция в строке: {e.start}-{e.end}")
                         print(f"битые байты: {raw_line[max(0, e.start-10):e.end+10]}")
                         return current_line_idx
                line_number += len(lines)
    return None

# функция для поиска строк с некорректным форматом данных (научная нотация, запятые в числах)
def find_format_error(file_path, separator=';', encoding='utf-8', chunk_size=15000):
    #функция
    if not os.path.exists(file_path):
        print("Файл не найден")
        return
    print(f"Поиск ошибок формата в {file_path}...")
    line_number = 0
    with open(file_path, 'r', encoding=encoding, errors='ignore') as f:
        while True:
            lines = f.readlines(chunk_size * 100) # читаем порцию данных
            if not lines:
                break
            for i, line in enumerate(lines):
                current_line_idx = line_number + i + 1
                # ищем признаки научной нотации или десятичной запятой в потенциальных числах
                # мы ищем последовательности типа '1,81E+07'
                if 'E+' in line or 'E-' in line:
                    print(f"Найдена строка с некорректным форматом:")
                    print(f"строка №: {current_line_idx}")
                    print(f"содержимое: {line.strip()}")
                    return current_line_idx
            line_number += len(lines)
    print("Специфических ошибок формата не обнаружено")
    return None

# функция для чтения файлов csv с предварительным определением кодировки
def smart_read_csv(file_path, encoding='auto', sep='auto', select_columns=None, force_dtypes=None, **kwargs):
    # импорт нужны либ
    import charset_normalizer
    import polars as pl
    #функция
    if encoding == 'auto':
        # Читаем первые 100К байт для анализа кодировки
        with open(file_path, 'rb') as f:
            raw_data = f.read(100000)
        
        # Используем charset_normalizer вместо chardet
        result = charset_normalizer.from_bytes(raw_data).best()
        detected_enc = result.encoding if result else 'utf-8'
        
        final_encoding = detected_enc.lower()
        
        # Защита от ложного ASCII: если в начале файла только английские буквы, 
        # лучше сказать Polars читать его как utf-8 (utf-8 полностью включает в себя ascii)
        if final_encoding == 'ascii':
            final_encoding = 'utf-8'
            
        # Корректируем BOM
        if 'sig' in final_encoding:
            final_encoding = 'utf-8-sig'
    else:
        final_encoding = encoding.lower()
    # разделитель (CleverCSV + защита от пустой строки)
    if sep == 'auto':
        final_sep = get_safe_delimiter(file_path, final_encoding)
    else:
        final_sep = sep
    # чтение
    try:
        return pl.read_csv(
            file_path, 
            encoding=final_encoding, 
            separator=final_sep, 
            columns=select_columns, 
            schema_overrides=force_dtypes,
            infer_schema_length=15000,
            #ignore_errors=True,
            #truncate_ragged_lines=True,
            **kwargs
        )
    except Exception as e:
        error_str = str(e).lower()
        # если ошибка в кодировке, запускаем твою исходную функцию
        if "unicode" in error_str or "invalid utf-8" in error_str:
            find_corrupted_line(file_path, encoding=final_encoding)
        # если ошибка парсинга (ComputeError), запускаем поиск формата
        elif "computeerror" in error_str or "could not parse" in error_str:
            print(f"Ошибка парсинга данных: {e}")
            find_format_error(file_path, separator=final_sep, encoding=final_encoding)
        else:
            print(f"Непредвиденная ошибка при чтении {file_path}: {e}")
        return None
# для преобразования наименования файлов и столбцов
def sanitize_spark_col(name: str) -> str:
    #функция
    mapping = {
        'а': 'a', 'б': 'b', 'в': 'v', 'г': 'g', 'д': 'd', 'е': 'e', 'ё': 'yo',
        'ж': 'zh', 'з': 'z', 'и': 'i', 'й': 'y', 'к': 'k', 'л': 'l', 'м': 'm',
        'н': 'n', 'о': 'o', 'п': 'p', 'р': 'r', 'с': 's', 'т': 't', 'у': 'u',
        'ф': 'f', 'х': 'kh', 'ц': 'ts', 'ч': 'ch', 'ш': 'sh', 'щ': 'shch',
        'ъ': '', 'ы': 'y', 'ь': '', 'э': 'e', 'ю': 'yu', 'я': 'ya'
    }
    s = str(name).lower()
    result = []
    for char in s:
        result.append(mapping.get(char, char))
    s = "".join(result)
    s = re.sub(r'[ \t\n\r\-]+', '_', s) # Заменяем пробелы и тире на подчеркивание
    s = re.sub(r'[^a-z0-9_]', '', s)# Оставляем только латиницу, цифры и _
    s = re.sub(r'_+', '_', s)# Схлопываем двойные __
    return s.strip('_')

def upload_folder_via_spark(
    spark_session: SparkSession, # сессия в спарк
    folder_path: str, # папка с файлами для загрузки
    schema_name: str, # схема в которой находится песочница
    catalog: str = None, # каталог cdh, где находится песочница
    table_name: str = "combined_table", # если загружается все в 1 таблицу то либо оставляем по умолчанию или ставим свое, для загрузки файлов по разным таблицам, не трогаем, будем по имени файла
    mode: str = 'append', # метод работы с данными, вставка или перезапись, если второе, пишем overwrite
    csv_delimiter: str = 'auto', # разделитель, по умолчанию автоматом, но если знаем, можем указать
    csv_encoding: str = 'auto', # кодировка в файле, если знаем можем указать
    split_tables: bool = False, # это пересекается с table_name также,
    table_prefix: str = "", # это для указания удобства для поиска своих таблицу, допустим сжатая фамилия "zmv_" и таблица будет выглядеть "zmv_" + каталог + схема + название таблицы
    select_columns: list = None, # выбор столбцов из csv
    force_dtypes: dict = None,
   chunks_mode: bool = True# режим дробления больших файлов

):
    # импорт нужных либ
    from IPython.display import clear_output, display, Markdown
    #функция
    # Установка оптимизаций Arrow
    spark_session.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    # Синхронизируем размер пакета Arrow с размером нашего чанка
    spark_session.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "200000")
    
    if not os.path.exists(folder_path): 
        raise FileNotFoundError(f"Папка не найдена: {folder_path}")
    csv_files = [f for f in os.listdir(folder_path) if f.endswith('.csv')]
    if not csv_files: 
        print(f"Нет CSV файлов в {folder_path}")
        return
    # накапливаем все статусные сообщения здесь
    log_messages = [f"Количество файлов к загрузке: {len(csv_files)}"]
    # создаем окно и сразу выводим первую строку
    status_handle = display(Markdown("\n\n".join(log_messages)), display_id=True)
    start_time = time.time()
    total_rows = 0
    # порог 100 МБ в байтах
    limit_mb = 100 * 1024 * 1024
    # перебираем файлы
    for i, file_name in enumerate(csv_files):
        file_path = os.path.join(folder_path, file_name)
        file_size = os.path.getsize(file_path)
        file_size_mb = file_size / (1024 * 1024)
        # формируем имя таблицы
        if split_tables:
            clean_name = sanitize_spark_col(os.path.splitext(file_name)[0])
            current_table = f"{table_prefix}{clean_name}"
        else:
            current_table = f"{table_prefix}{table_name}"
        full_table_path = f"{catalog}.{schema_name}.{current_table}" if catalog is not None else f"{schema_name}.{current_table}"
        # добавляем строку "в процессе"
        current_log_idx = len(log_messages)
        log_messages.append(f"Загрузка: {file_name} ({file_size_mb:.1f} MB) ...")
        status_handle.update(Markdown("\n\n".join(log_messages)))
        try:
            # читаем файл через функцию умного чтения csv файлов (теперь на Polars)
            ldf = smart_read_csv(file_path, encoding = csv_encoding, sep = csv_delimiter, select_columns = select_columns, force_dtypes = force_dtypes)
            if ldf is None:
                log_messages[current_log_idx] = f"Внимание: {file_name} > Ошибка чтения"
                status_handle.update(Markdown("\n\n".join(log_messages)))
                continue
                raise ValueError(f"Не удалось загрузить файл, загрузка остановлена")
            # чистим наименования столбцов (используем Polars rename)
            new_cols = {c: sanitize_spark_col(c) for c in ldf.columns}
            ldf = ldf.rename(new_cols)
            # chunks_mode
            if chunks_mode and file_size > limit_mb:
                chunk_size_rows = 100000 # размер одного куска (строк)
                num_rows = ldf.height
                for start_row in range(0, num_rows, chunk_size_rows):
                    chunk_ldf = ldf.slice(start_row, chunk_size_rows)
                    # Передача через Pandas с включенным Arrow в Spark
                    pdf = chunk_ldf.to_pandas()
                    sdf = spark_session.createDataFrame(pdf)
                    # режим записи: overwrite только для самого первого куска самого первого файла 
                    # (или первого куска каждого файла, если таблицы разные)
                    is_first_chunk = (start_row == 0)
                    current_mode = mode if (is_first_chunk and (split_tables or i == 0)) else "append"
                    sdf.write.format("iceberg").mode(current_mode).saveAsTable(full_table_path)
            else:
                # стандартная загрузка целиком
                pdf = ldf.to_pandas()
                sdf = spark_session.createDataFrame(pdf)
                current_mode = mode if (split_tables or i == 0) else "append"
                sdf.write.format("iceberg").mode(current_mode).saveAsTable(full_table_path)
            rows = ldf.height
            total_rows += rows
            # обновляем текущую строку на "Загружен"
            log_messages[current_log_idx] = f"Загружен: {file_name} ({file_size_mb:.1f} MB) > cdh_ice.{full_table_path}"
            status_handle.update(Markdown("\n\n".join(log_messages)))
        except Exception as e:
            print(f"Ошибка в файле {file_name}: {e}")
            log_messages[current_log_idx] = f"Внимание: {file_name} > Ошибка Spark"
            status_handle.update(Markdown("\n\n".join(log_messages)))
            continue
    # финальный статус в окне
    final_summary = f"\nГотово! Всего загружено строк: {total_rows} за {time.time()-start_time:.1f} сек."
    log_messages.append(final_summary)
    status_handle.update(Markdown("\n\n".join(log_messages)))

# функция быстрой выгрузки
def get_data_from_cdh(qr, conn_prm):
    # импорт нужных либ
    import warnings
    from trino.dbapi import connect
    from urllib3.exceptions import InsecureRequestWarning
    warnings.simplefilter('ignore', InsecureRequestWarning)
    import pandas as pd
    #функция
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with connect(**conn_prm) as conn:
            return pd.read_sql(qr, conn)

def auth_params():
    # импорт нужных либ
    from trino.auth import BasicAuthentication
    from getpass import getpass
    #функция
    return {
            'host': '**.**.**.x.ru', 'port': **, 
            'auth': BasicAuthentication(os.environ.get('JUPYTERHUB_USER'), getpass(prompt='Пароль: ')),
            'catalog': 'cdh_ice', 'schema': 'default', 
            'http_scheme': 'https', 'verify': False
        }
        
# для hive таблиц, каждую таблицу кидаем в папку schemas, где название файла = название таблицы
def get_spark_meta(schema_name):
    #функция
    file_path = os.path.join('schemas', f"{schema_name}.txt")
    # Список стандартных типов Spark для проверки
    SPARK_TYPES = [
        'TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'LONG', 'FLOAT', 'DOUBLE', 
        'DECIMAL', 'STRING', 'BINARY', 'BOOLEAN', 'TIMESTAMP', 'DATE'
    ]
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Файл схемы {file_path} не найден!")
    with open(file_path, 'r', encoding='utf-8') as f:
        content = f.read()
    columns = content.split(',')
    clean_columns = []
    for col_def in columns:
        col_def = col_def.strip()
        if not col_def: continue
        # Запоминаем оригинал для лога
        original_def = col_def
        # --- Очистка ---
        # STRING(n), VARCHAR(n), CHAR(n) -> STRING
        col_def = re.sub(r'(STRING|VARCHAR|CHAR)\d+\d+', r'STRING', col_def, flags=re.IGNORECASE)
        # DOUBLE PRECISION -> DOUBLE
        col_def = re.sub(r'DOUBLE\s+PRECISION', 'DOUBLE', col_def, flags=re.IGNORECASE)
        # INTEGER -> INT
        col_def = re.sub(r'\bINTEGER\b', 'INT', col_def, flags=re.IGNORECASE)
        # --- Валидация ---
        # Выделяем тип (все, что после последнего пробела)
        parts = col_def.split()
        if len(parts) >= 2:
            col_type = parts[-1].upper()
            # Проверяем, есть ли тип в нашем списке простых типов
            # Если в типе есть <, >, { или }, значит это сложная структура
            if not any(t in col_type for t in SPARK_TYPES) or '<' in col_type:
                print(f"Внимание: в колонке '{parts[0]}' обнаружен сложный или нестандартный тип: {col_type}")
                print(f"Оригинал: {original_def}")
        clean_columns.append(col_def)
    spark_ddl = ", ".join(clean_columns)
    return spark_ddl

# чистим свои таблицы в песочнице с подтверждением удаления
def cleanup_sandbox_tables(spark_session, schema, prefix):
    # импорт нужных либ
    from IPython.display import clear_output, display, Markdown
    #функция
    # сбор списка таблиц
    full_schema_path = f"{schema}"
    try:
        tables_df = spark_session.sql(f"SHOW TABLES IN {full_schema_path}")
        all_tables = [row['tableName'] for row in tables_df.collect()]
        target_tables = [t for t in all_tables if t.startswith(prefix)]
    except Exception as e:
        print(f"Ошибка при получении списка таблиц: {e}")
        return
    if not target_tables:
        print(f"Таблиц с префиксом '{prefix}' не найдено.")
        return
    print(f"Найдено таблиц для проверки: {len(target_tables)}")
    # перебор таблиц
    for i, table_name in enumerate(target_tables):
        full_path = f"{full_schema_path}.{table_name}"
        # выводим текущий статус
        display(Markdown(f"[{i+1}/{len(target_tables)}] Обработка: {full_path}"))
        # ждем ввода пользователя
        choice = input("Удалить? (y-да/n-нет/q-выйти): ").lower().strip()
        if choice == 'y':
            try:
                spark_session.sql(f"DROP TABLE IF EXISTS {full_path}")
                print(f"Удалено: {table_name}")
            except Exception as e:
                print(f"Ошибка удаления {table_name}: {e}")
        elif choice == 'q':
            print("Выход из функции. Процесс остановлен.")
            break
        elif choice == 'n':
            print(f"Пропущено: {table_name}")
        else:
            print("Неверный ввод, таблица пропущена.")
        # Очищаем экран для следующей таблицы (опционально, чтобы не плодить лог)
        # clear_output(wait=True) 
    print("\n Проверка завершена.")
# Запуск
# cleanup_sandbox_tables_safe(spark, "catalog", "schema", "zmv_")

def last_day_of_the_month(yyyy_mm_dd):
    # импорт нужных либ
    import calendar
    #функция
    dt = datetime.strptime(yyyy_mm_dd, '%Y-%m-%d')
    # monthrange возвращает (день_недели_первого_числа, количество_дней_в_месяце)
    _, last_day = calendar.monthrange(dt.year, dt.month)
    res = dt.replace(day=last_day).strftime('%Y-%m-%d')
    return res

# передает путь к таблице в hive на основании двух элменетов 'schema.table_name'
def hive_tbl_fix_name(path_to_table:str):
    schema_name, table_name = path_to_table.lower().split('.')
    full_name_path = f"/**/**/warehouse/{schema_name}.db/{table_name}/"
    return full_name_path

# заполнить переменную параметрами
def fill_path(template, config):
    #функция
    # Находим все ключи в фигурных скобках
    keys = re.findall(r"\{(.*?)\}", template)
    result = template
    for key in keys:
        # Вместо getattr берем значение из переданного словаря config
        # Если ключа нет в словаре, вернется строка-заглушка
        val = config.get(key, f"<{key}_NOT_FOUND>")
        result = result.replace(f"{{{key}}}", str(val))
    return result
    
# если нужно передать список, то проверяем и конвертируем при необходимости
def normalize_to_list(val):
    if val is None:
        return None
    return [val] if isinstance(val, str) else list(val)

# определение полного имени таблицы из справочника
def get_tbl_info(table_alias: str, logger: logging.Logger, data_space: str = 'CDH', iter_config: dict = {}, metastore: dict = {}):
    #функция
    # table_name - наименование переменной в справочнике таблиц tbl_store
    # data_space - HIVE or CDH
    # читаем необходимые данные по таблицам
    params = metastore[table_alias][data_space]
    tbl_schema = None
    tbl_type = None
    tbl_num_partitions = None
    tbl_repartition_cols = None
    tbl_partition_by_cols = None
    tbl_sortWithinPartitions = None
    tbl_spark_df_schema = None
    if data_space.upper() in ['CDH']:
        tbl_path = fill_path(params.get('table_path'), iter_config)
        if tbl_path is None:
            logger.info(f"Витрина для таблицы {table_alias} отсутствует в файле настроек для CDH. Добавьте или используйте HIVE.")
            return
    elif data_space.upper() == 'CDH_SNDB':
        tbl_path = fill_path(params.get('table_path'), iter_config)
        if tbl_path is None:
            logger.info(f"Витрина для таблицы {table_alias} отсутствует в файле настроек для CDH. Добавьте или используйте HIVE.")
            return
        # параметры для записи
        tbl_num_partitions = params.get('num_partitions')
        tbl_repartition_cols = normalize_to_list(params.get('repartition_cols'))
        tbl_partition_by_cols = normalize_to_list(params.get('partition_by_cols'))
        tbl_sortWithinPartitions= normalize_to_list(params.get('sortWithinPartitions'))
        tbl_spark_df_schema = params.get('spark_df_schema')
    elif data_space.upper() == 'HIVE':
        # параметры из файла
        tbl_fullname = params.get('table_path')
        # тип хранения
        tbl_type = params.get('table_type')
        # полный путь в hive
        tbl_path = fill_path(hive_tbl_fix_name(tbl_fullname), iter_config)
        # проверяем есть ли схема к таблице
        file_schema = Path(os.path.join('schemas', f"{tbl_fullname}.txt"))
        # проверяем, что схема есть
        if file_schema.is_file():
            tbl_schema = get_spark_meta(tbl_fullname)
    # возвращаем путь к таблице (обычный cdh + полный к hive)
    return {
        'table_alias': table_alias,
        'data_space': data_space,
        'tbl_path': tbl_path,
        'tbl_schema': tbl_schema,
        'tbl_type': tbl_type,
        'tbl_num_partitions': tbl_num_partitions,
        'tbl_repartition_cols': tbl_repartition_cols,
        'tbl_partition_by_cols': tbl_partition_by_cols,
        'tbl_sortWithinPartitions':tbl_sortWithinPartitions,
        'tbl_spark_df_schema':tbl_spark_df_schema
    }

# функция для чтения таблиц в одном формате, параметры для чтения расположены в корне проекта prj_1_params и передается через переменную metastore
def tbl_read(spark_session: SparkSession, logger: logging.Logger, tbl_info: dict = {}):
    #функция
    table_alias = tbl_info.get('table_alias')
    data_space = tbl_info.get('data_space')
    tbl_path = tbl_info.get('tbl_path')
    tbl_schema = tbl_info.get('tbl_schema')
    tbl_type = tbl_info.get('tbl_type')
    # в зависимости от источника данных
    if data_space.upper() == 'HIVE':
        # читаем, но предварительно проверяем схему
        if tbl_schema is not None:
            tbl = spark_session.read.format(tbl_type).schema(tbl_schema).option("mergeSchema", "true").load(tbl_path)
        else:
            tbl = spark_session.read.format(tbl_type).option("mergeSchema", "true").load(tbl_path)
    elif data_space.upper() in ['CDH','CDH_SNDB']:
        tbl = spark_session.table(tbl_path)
    else:
        logger.info(f"Такой настройки data_space == {data_space} нет в функции, проверьте написание.")
        return
    # возвращаем полученный результат
    logger.info(f"-- таблица {tbl_path} прочитана")
    return tbl
    
def tbl_write(
    spark_session: SparkSession, 
    logger: logging.Logger, 
    df: DataFrame, 
    tbl_info: dict = {}, 
    is_force: bool = False,
    action: str = "createOrReplace"
):
    # читаем необходимые данные по таблицам
    tbl_path = tbl_info.get('tbl_path')
    tbl_num_partitions = tbl_info.get('tbl_num_partitions')
    tbl_repartition_cols = tbl_info.get('tbl_repartition_cols')
    tbl_partition_by_cols = tbl_info.get('tbl_partition_by_cols')
    tbl_sortWithinPartitions = tbl_info.get('tbl_sortWithinPartitions')
    tbl_spark_df_schema = tbl_info.get('tbl_spark_df_schema')
    
    props = {
        "write.format.default": "parquet",
    }
    #print(tbl_path, tbl_num_partitions, tbl_repartition_cols, tbl_partition_by_cols, tbl_sortWithinPartitions)
    # проверяем существует ли таблица в каталоге
    if_exists = spark_session.catalog.tableExists(tbl_path)
    try:
        if not if_exists or is_force:
            start_write = time.perf_counter() # Засекаем старт
            # 0. Кастомизация типов перед началом записи
            if tbl_spark_df_schema is not None:
                df = cast_df_types(df, tbl_spark_df_schema)
            # 1. Динамический repartition
            if tbl_num_partitions is not None and tbl_repartition_cols is not None:
                df = df.repartition(tbl_num_partitions, *tbl_repartition_cols)
            elif tbl_num_partitions is not None:
                df = df.repartition(tbl_num_partitions)
            elif tbl_repartition_cols is not None:
                df = df.repartition(*tbl_repartition_cols)
            # 2. Динамический sortWithinPartitions
            if tbl_sortWithinPartitions is not None:
                df = df.sortWithinPartitions(*tbl_sortWithinPartitions)
            #logger.info(f"Количество партиций в DataFrame перед записью: {df.rdd.getNumPartitions()}")
            # 3. Конструируем DataFrameWriter
            writer = df.writeTo(tbl_path)
            # 4. Указываем провайдер
            writer = writer.using("iceberg")
            # 5. Динамически добавляем свойства таблицы (tableProperty)
            for key, val in props.items():
                writer = writer.tableProperty(key, str(val))
            # 6. Динамический partitionedBy (ВАЖНО: в V2 API с 'ed' на конце)
            if tbl_partition_by_cols is not None:
                writer = writer.partitionedBy(*tbl_partition_by_cols)
            # 7. Выполняем конечное действие (createOrReplace, create, overwritePartitions и т.д.)
            if hasattr(writer, action):
                logger.info(f"Запись таблицы {tbl_path} в CDH...")
                # запись
                getattr(writer, action)()
                # окончание записи
                end_write = time.perf_counter() # Засекаем конец
                write_duration = round(end_write - start_write, 2)
                logger.info(f"Запись завершена успешно за {write_duration} сек.")
            else:
                raise ValueError(f"Неизвестное действие writer.{action}()")
    except Exception as e:
        logger.info(f"Непредвиденная ошибка при записи таблицы {tbl_path}: {e}")

# аналог функции ДАТАМЕС()
def edate(date_str, unit, value):
    # импорт нужных либ
    from dateutil.relativedelta import relativedelta
    #функция
    dt = datetime.strptime(date_str, '%Y-%m-%d')
    mapping = {'year': 'years', 'month': 'months', 'day': 'days'}
    new_dt = dt + relativedelta(**{mapping[unit]: value})
    return new_dt.strftime('%Y-%m-%d')


# создает из словаря таблицу спарк, удобно для меппинга
# -- словарь в виде {'row_1_col_1_value': 'row_1_col_2_value'}
def df_from_ref(spark: SparkSession, ref_data: list, col_names: list):
    df = spark.createDataFrame(ref_data, schema=col_names)
    return df

# сохраняем pyspark df в csv
def save_pdf_to_csv(pdf, filepath_save, filename_save):
    # полный путь файла
    fullpath = f'{filepath_save}{filename_save}.csv'
    # сохранение
    pdf.toPandas().to_csv(fullpath, sep = ';', index = False)

def is_month_finished(period_start_date: str) -> bool:
    """
    Проверяет, завершился ли месяц, переданный в формате 'YYYY-MM-DD'.
    Возвращает True, если месяц уже в прошлом, и False, если он текущий или будущий.
    """
    # 1. Парсим входящую строку в объект даты
    input_date = datetime.strptime(period_start_date, '%Y-%m-%d')
    # 2. Получаем текущую дату на сегодняшний день
    current_date = datetime.today()
    # 3. Сравниваем кортежи (Год, Месяц)
    # Кортеж текущего месяца, например, для мая 2026 года будет (2026, 5)
    if (input_date.year, input_date.month) < (current_date.year, current_date.month):
        return True
    return False

def check_need_reload(current_date, force_dates):
    """Вспомогательная функция для определения флага is_reload"""
    return current_date in force_dates

def setup_logger(
    log_dir: str, log_filename: str, logger_name: str = "spark_pipeline"
) -> logging.Logger:
    # импорт либ
    from pathlib import Path
    # функция
    """Инициализирует логгер с записью в ячейку и в файл."""
    log_path = Path(log_dir)
    log_path.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(logger_name)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    # Сбрасываем прошлые хендлеры, чтобы логи не дублировались при перезапусках ячеек
    if logger.hasHandlers():
        logger.handlers.clear()
    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S"
    )
    # 1. Вывод под ячейку в Jupyter
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    # 2. Вывод в файл
    full_log_path = log_path / log_filename
    file_handler = logging.FileHandler(
        full_log_path, mode="a", encoding="utf-8"
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    logger.info(f"--- Логгер запущен. Файл: {full_log_path} ---")
    return logger
    

def retry_step(attempts: int = 3, delay: int = 60):
    """Декоратор повторных попыток для методов класса.
    Автоматически использует self.logger текущего экземпляра класса.
    """
    def decorator(func):
        from functools import wraps
        @wraps(func)
        def wrapper(self, *args, **kwargs):
            # Достаем логгер прямо из self экземпляра класса при вызове метода
            logger = getattr(self, "logger", None) or logging.getLogger(
                "spark_pipeline"
            )
            for i in range(1, attempts + 1):
                try:
                    logger.info(
                         f"Запуск: {func.__name__} (Попытка {i}/{attempts})"
                    )
                    return func(self, *args, **kwargs)
                except Exception as e:
                    logger.error(f"Ошибка в {func.__name__}: {e}")
                    if i == attempts:
                         raise e
                    logger.info(f"Ожидание {delay}с перед повтором...")
                    time.sleep(delay)
        return wrapper
    return decorator
    
# сохранение в память/диск
def safe_persist(df, old_df=None):
    #функция
    safe_unpersist(old_df)
    return df.persist(StorageLevel.MEMORY_AND_DISK)
    
def safe_unpersist(df: DataFrame) -> bool:
    """Безопасно очищает кэш DataFrame."""
    from functools import wraps
    # функция
    try:
        if df is not None and isinstance(df, DataFrame) and df.is_cached:
            df.unpersist(blocking=True)
            return True
        return False
    except Exception as e:
        return False
        
def spark_app_name_gen(custom_name = None):
    ln_prefix = os.environ.get('JUPYTERHUB_USER').split('.')[1].translate(str.maketrans('', '', 'aeiouyAEIOUY')) # фамилия без гласных для префикса в название записываемой таблицы
    spark_app_name = f"xcb_{ln_prefix}_{datetime.now().strftime('%Y%m%d_%H%M')}" if custom_name is None else f"xcb_{custom_name}_{datetime.now().strftime('%Y%m%d_%H%M')}"
    return spark_app_name

def cast_df_types(df: DataFrame, target_types: Dict[str, str]) -> DataFrame:
    """
    Приводит типы колонок в PySpark DataFrame на основе переданного словаря.
    :param df: Исходный PySpark DataFrame.
    :param target_types: Словарь маппинга {'имя_колонки': 'целевой_тип'},
                          например {'is_lib': 'tinyint', 'amt': 'decimal(9, 2)'}.
    :return: Преобразованный PySpark DataFrame.
    """
    if not target_types:
        return df
    exprs = [
        F.col(c).cast(target_types[c]).alias(c) if c in target_types else F.col(c)
        for c in df.columns
    ]
    return df.select(*exprs)

# функция для сохранения датафрейма в файл CSV или Excel
def export_dataframe(
    df: Union[SparkDataFrame, pd.DataFrame],
    base_filename: str,
    file_format: str = "CSV",
    output_dir: str = ".",
) -> str:
    """Сохраняет датафрейм Spark или Pandas в формате CSV или Excel.
    :param df: Исходный датафрейм (Spark DataFrame или Pandas DataFrame)
    :param base_filename: Базовое имя файла (без даты и расширения)
    :param file_format: 'CSV' или 'Excel' (регистронезависимый, по умолчанию
        'CSV')
    :param output_dir: Папка для сохранения (по умолчанию текущая директория)
    :return: Полный путь к сохраненному файлу
    """
    # Максимальное кол-во СТРОК ДАННЫХ на 1 листе Excel (1 048 576 минус 1 строка заголовка)
    EXCEL_MAX_ROWS = 1_048_575
    # 1. Валидация формата
    norm_format = file_format.strip().lower()
    if norm_format not in ("csv", "excel"):
        raise ValueError(
            "Некорректный формат. Допустимые значения: 'CSV' или 'Excel'."
        )
    # 2. Формирование имени файла: filename_yyyymmdd_hhmm.ext
    timestamp = datetime.now().strftime("%Y%m%d_%H%M")
    ext = "xlsx" if norm_format == "excel" else "csv"
    file_name = f"{base_filename}_{timestamp}.{ext}"
    full_path = os.path.join(output_dir, file_name)
    # 3. Приведение к Pandas DataFrame
    if isinstance(df, SparkDataFrame):
        # Конвертируем Spark DataFrame в Pandas для сохранения в один файл
        pdf = df.toPandas()
    elif isinstance(df, pd.DataFrame):
        pdf = df
    else:
        raise TypeError(
            "df должен быть объектом pyspark.sql.DataFrame или pandas.DataFrame"
        )
    total_rows = len(pdf)
    # 4. Сохранение в Excel
    if norm_format == "excel":
        # Проверка лимита строк
        if total_rows > EXCEL_MAX_ROWS:
            print(
                "Количество строк превышает предел допустимого для 1 листа Excel, "
                "данные будут разделены на несколько листов."
            )
            # Пауза 3 секунды для возможности отмены (Ctrl+C в терминале)
            time.sleep(3)
        with pd.ExcelWriter(full_path, engine="openpyxl") as writer:
            # Если датафрейм пустой - просто создаем 1 пустой лист
            if total_rows == 0:
                pdf.to_excel(writer, sheet_name="Лист1", index=False)
            else:
                # Разбивка на листы, если строк > EXCEL_MAX_ROWS
                for i in range(0, total_rows, EXCEL_MAX_ROWS):
                    sheet_num = (i // EXCEL_MAX_ROWS) + 1
                    chunk = pdf.iloc[i : i + EXCEL_MAX_ROWS]
                    chunk.to_excel(
                         writer, sheet_name=f"Лист{sheet_num}", index=False
                    )
    # 5. Сохранение в CSV
    elif norm_format == "csv":
        pdf.to_csv(full_path, sep=";", encoding="utf-8", index=False)
    print(f"Файл успешно сохранен: {full_path}")
    return full_path

# функция для преобразования флагов в читаемые значения
def decode_flag_columns(
    df: DataFrame, 
    mapping_dict: Dict[Any, str] = {0: 'Нет', 1: 'Да', -1: 'Итого'},
    prefix: str = "is_"
) -> DataFrame:
    """
    Преобразует числовые флаги в текстовые значения на основе словаря маппинга
    для всех колонок, начинающихся с указанного префикса (по умолчанию 'is_').
    :param df: Исходный PySpark DataFrame
    :param mapping_dict: Словарь значений {код: 'Текстовое значение'}
    :param prefix: Префикс колонок с флагами (по умолчанию 'is_')
    :return: Преобразованный PySpark DataFrame
    """
    if not mapping_dict:
        return df
    exprs = []
    for c in df.columns:
        # Проверяем, начинается ли колонка с префикса 'is_'
        if c.startswith(prefix):
            expr = None
            # Динамически собираем цепь условий .when() по словарю
            for code, label in mapping_dict.items():
                if expr is None:
                    expr = F.when(F.col(c) == code, F.lit(label))
                else:
                    expr = expr.when(F.col(c) == code, F.lit(label))
            # Если попадет неизвестное значение - кастуем к строке "как есть"
            expr = expr.otherwise(F.col(c).cast("string")).alias(c)
            exprs.append(expr)
        else:
            # Все остальные колонки оставляем без изменений
            exprs.append(F.col(c))
    return df.select(*exprs)

def build_iterative_rollup(
    spark: SparkSession,
    input_df: DataFrame,
    logger: logging.Logger,
    group_cols: List[str],
    agg_exprs: List[Any],
    target_tbl: str,
    is_reload: bool = False
):
    """
    Итеративный расчет срезов ROLLUP с динамической агрегацией и порядком колонок.
    :param spark: Сессия Spark
    :param input_df: Исходный DataFrame
    :param group_cols: Список колонок группировки в порядке ROLLUP
    :param agg_exprs: Список агрегационных выражений (F.sum(), F.countDistinct() и т.д.)
   :param target_tbl: Имя целевой таблицы в Iceberg
    """
    # 1. Запоминаем исходные типы данных всех измерений
    col_type_map = {field.name: field.dataType for field in input_df.schema}
    # 2. Собираем список для перебора вариаций - 1 элемент всегда обязательный
    fixed_cols = group_cols[0:1]
    # 3. Остальные колонки
    cube_cols = group_cols[1:]
    # -- все измерения вместе для формирования схемы таблицы
    all_dimensions = fixed_cols + cube_cols
    # 4. Генерируем все комбинации
    slice_combinations = []
    for r in range(len(cube_cols), -1, -1):
        for sub_cols in itertools.combinations(cube_cols, r):
            # user_id всегда на первом месте + текущая комбинация
            slice_combinations.append(fixed_cols + list(sub_cols))
    # Переменная для динамической фиксации названий агрегационных колонок
    metric_cols = []
    for gid, current_cols in enumerate(slice_combinations):
        #print(f"[{gid + 1}/{total_slices}] Расчет среза по колонкам: {current_cols}...")
        # Выполняем группировку и агрегацию
        slice_df = input_df.groupBy(*current_cols).agg(*agg_exprs)
        # На первом срезе автоматически определяем имена итоговых метрик
        if not metric_cols:
            metric_cols = [c for c in slice_df.columns if c not in current_cols]
        # Сохраняем исходный порядок missing-колонок (через list comprehension вместо set)
        missing_cols = [c for c in group_cols if c not in current_cols]
        # Добавляем отсутствующие колонки с маркером -1 в их родном типе
        for c in missing_cols:
            orig_type = col_type_map[c]
            slice_df = slice_df.withColumn(c, F.lit("-1").cast(orig_type))
        # Добавляем системный идентификатор среза
        slice_df = slice_df.withColumn("slice_gid", F.lit(gid).cast("integer"))
        # Сборка схемы group_cols + slice_gid + metric_cols
        ordered_schema = group_cols + ["slice_gid"] + metric_cols
        slice_df = slice_df.select(*ordered_schema)
        # Запись в Iceberg
            #slice_df.writeTo(target_tbl).using("iceberg").createOrReplace()
        tbl_write(
            spark_session = spark, 
            logger = logger, 
            df = slice_df,
            tbl_info = target_tbl,
            action = "createOrReplace" if gid == 0 else "append",
            is_force = is_reload
        )
        logger.info(f"-- срез {gid + 1} загружен")
    logger.info(f"Загрузка всех срезов завершена!")

def decode_rollup_columns(
    df: DataFrame,
    cols_to_replace: Optional[List[str]] = None,
    mapping_dict: Dict[int, str] = {-1: 'Итого', 0: 'Нет', 1: 'Да'}
) -> DataFrame:
    """
    Заменяет сервисные маркеры и флаги (-1, 0, 1) на текстовые значения.
    :param df: Исходный PySpark DataFrame
    :param cols_to_replace: Список колонок для замены. Если None или [], обрабатываются все колонки.
    :param mapping_dict: Справочник замен с целочисленными ключами {-1: 'Итого', 0: 'Нет', 1: 'Да'}
    :return: Преобразованный PySpark DataFrame
    """
    if not mapping_dict:
        return df
    # Если список колонок не передан или пуст - перебираем все столбцы
    target_cols = set(cols_to_replace) if cols_to_replace else set(df.columns)
    # Карта типов данных колонок из схемы (например, {'user_id': 'bigint', 'is_lib': 'tinyint', 'cat_name': 'string'})
    dtypes_dict = dict(df.dtypes)
    exprs = []
    for col_name in df.columns:
        if col_name in target_cols:
            col_type = dtypes_dict[col_name].lower()
            is_string_col = "string" in col_type
            expr = None
            for code, label in mapping_dict.items():
                # Для строковых колонок ищем строковый аналог ключа ("-1"), для числовых - исходный int (-1)
                match_val = str(code) if is_string_col else code
                if expr is None:
                    expr = F.when(F.col(col_name) == match_val, F.lit(label))
                else:
                    expr = expr.when(F.col(col_name) == match_val, F.lit(label))
            # Все остальные значения кастуем к string, чтобы не было конфликта типов с новыми строковыми метками
            expr = expr.otherwise(F.col(col_name).cast("string")).alias(col_name)
            exprs.append(expr)
        else:
            exprs.append(F.col(col_name))
    return df.select(*exprs)

# создает диапазон дат для перебора
def get_monthly_range(min_date_str, max_date_str):
    # Превращаем строки в объекты дат
    start_date = datetime.strptime(min_date_str, '%Y-%m-%d').date()
    end_date = datetime.strptime(max_date_str, '%Y-%m-%d').date()
    
    current_date = datetime.now().date()
    current_month_start = current_date.replace(day=1)
    
    # Гарантируем, что обе даты стоят на 1-м числе для корректного шага
    start_date = start_date.replace(day=1)
    
    # Собираем список дат от start_date до end_date включительно
    date_list = []
    while start_date <= end_date:
        date_list.append(start_date.strftime('%Y-%m-%d'))
        start_date += relativedelta(months=1)# Шагаем ровно на 1 месяц вперед
        
    return date_list