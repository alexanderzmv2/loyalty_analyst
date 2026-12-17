import sys
# добавляем базовые функции в проект из системной папки
target_dir = '/home/jovyan/##/sys' # НЕ ИЗМЕНЯТЬ!
if target_dir not in sys.path:
sys.path.append(target_dir)
#  импорт
from common_tools import retry_step
import time
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import Row
from functools import reduce
from itertools import chain
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType

# ==========================================================================================
# ETL
# ==========================================================================================
class fc_etl_pipeline:
def __init__(self, spark, params, tools_lib, logger):
"""
        Инициализация конвейера.
        Все сквозные объекты, сессия self.spark и справочники параметров сохраняются в контексте класса (self).
        """
self.spark = spark
self.params = params
self.tools_lib = tools_lib
self.logger = logger

# Наш State Registry (Каталог данных / Реестр состояний) живет внутри класса
        self.state = {}

def set_context(self, state_dict):
"""Метод для быстрого переключения/наследования контекстов между уровнями пайплайна"""
        self.state = state_dict.copy()

# ------------------------------------------------------------------------------------------
# 1. STATIC & VERSIONED TABLES
# ------------------------------------------------------------------------------------------
# -- 1.1. PERS_REC (VER)
# ------------------------------------------------------------------------------------------
@retry_step(attempts=3, delay=60)
def load_pers_rec(self, iter_config, is_reload: bool = False):
"""
        Загрузка персональных рекомендаций на отчетную дату
        """
        self.logger.info(f"Начинаем чтение таблицы PERS_REC для даты {iter_config['PERIOD_START_DATE']}")
        # получаем данные таблицы
        tbl_info_r = self.tools_lib.get_tbl_info('PERS_REC', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        prs_rec_cdh = (
            # Читаем таблицу через твой стандартный метод
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
            # Фильтруем по дате (важно делать это как можно раньше)
            .filter(F.col('start_date') == iter_config['PERIOD_START_DATE'])
            # Убираем ноябрьские, которые не получили персонализацию и успели выбрать дефолт
            .join(
                self.spark.table('cdh_##.zmv_lk_pers_list_exclude'),
                on = ['code_tc', 'start_date', 'user_id'],
                how = 'left_anti'
            )
            # Выбираем и переименовываем колонки
            .select(
                'user_id',
                'group_id',
                'model_settings',
                'code_tc',
                F.col('gg_uid').alias('src_category_rk'), # Даемпонятное имя
                'name',
                'pos',
                'category_type',
                F.coalesce(F.col('cb_plastic'),F.lit(0)).alias('cb_plastic'),
                F.coalesce(F.col('cb_virtual'),F.lit(0)).alias('cb_virtual')
            )
        )
        # выделяем сразу из этого списка уникальных (используется только для разметки в апп-сессиях)
        prs_rec_uniq_cdh = (
            prs_rec_cdh
            .select(
                'code_tc', 
                'user_id'
            )
            .distinct()
            .select(
                'code_tc',
                'user_id',
                F.lit(1).alias('is_pers')
            )
        )
        # выделяем перечень партнеров, чтобы проставить по ним флаги
        prs_rec_cdh_partners = self.tools_lib.safe_persist((
            prs_rec_cdh
            .filter(
                F.col('category_type').like('%partner')
            )
            .select(
                'src_category_rk',
                F.lit(1).alias('is_cat_partner')
            )
            .distinct()
        ), 'prs_rec_cdh_partners')
        # возвращаем все датафреймы
        self.state.update({
            'prs_rec_cdh': prs_rec_cdh, 
            'prs_rec_uniq_cdh': prs_rec_uniq_cdh, 
            'prs_rec_cdh_partners': prs_rec_cdh_partners
        })
        
    # ------------------------------------------------------------------------------------------
    # -- 1.2. CATEGORY_HIST (VER)
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_cat_hist(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Начинаем чтение таблицы CATEGORY_HIST для даты {iter_config['PERIOD_START_DATE']}")
        # получаем данные таблицы
        tbl_info_r = self.tools_lib.get_tbl_info('CATEGORY_HIST', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # Строим план трансформации данных (Lazy Evaluation)
        cat_hist_cdh = (
            # Читаем данные по эксперименту персонализации любимых категорий, справочник категорий
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
            # Фильтруемся по дате
            .filter(
                (F.col('start_dttm') == iter_config['PERIOD_START_DATE']) &
                (F.col('fu_format_dk').isin('TC1','TC2')) &
                (F.col('active_flg') == 1) &
                (F.col('delete_flg') == 0)
            )
            .withColumnsRenamed(
                {
                'fu_format_dk':'code_tc',
                'priority_value':'pos',
                'fvrt_category_id':'src_category_rk',
                'start_dttm':'start_date',
                'partner_flg':'is_cat_partner',
                'promo_flg':'is_cat_promo',
                'no_include_personal_list_flg':'is_secret_lk'
                }
            )
            .withColumns(
                {
                'category_type': F.expr("CASE WHEN is_cat_partner == 1 THEN 'partner' ELSE 'default' END")
                }
            )
            .select(
                'code_tc',
                'src_category_rk',
                'fvrt_category_nm',
                'is_cat_promo',
                'is_cat_partner',
                F.coalesce(F.col('cb_virtual_value'),F.lit(0)).alias('cb_virtual_def'),
                'start_date',
                'pos',
                'category_type',
                'is_secret_lk',
                'secret_flg'
            )
        )
        # читаем (перед этим если был кэш очищаем)
        cat_hist_cdh = self.tools_lib.safe_persist(cat_hist_cdh, 'cat_hist_cdh')
        # секретные
        cat_hist_secret = (
            cat_hist_cdh
            .filter(
                F.col('is_secret_lk') == 1
            )
            .select(
                'src_category_rk',
                'is_secret_lk'
            )
        )
        # возвращаем все датафреймы
        self.state.update({
            'cat_hist_cdh':cat_hist_cdh,
            'cat_hist_secret':cat_hist_secret
            })

        
    # ------------------------------------------------------------------------------------------
    # -- 1.4.1 USER_SOURCE_EVENTS (VER)
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_app_metric_events(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Начинаем чтение таблицы USER_SOURCE_EVENTS для даты {iter_config['PERIOD_START_DATE']}")
        # - AppMetric
        json_schema = StructType([
            StructField("screen_name", StringType(), True),
            StructField("favorite_categories", StringType(), True),
            StructField("subject", StringType(), True),
            StructField("object", StringType(), True),
            StructField("btn_name", StringType(), True),
            StructField("cr_select", StringType(), True)
        ])
        # Периоды дат
        dt_early = iter_config['PERIOD_EARLY_CHOSEN']
        dt_start = iter_config['PERIOD_START_DATE']
        dt_end= iter_config['PERIOD_END_DATE_NFD']
        # Конфигурация: (таблица сети, собственный code_tc, код кросс-сети, id кросс-сети в JSON)
        # Например: из tc1 ищем cr_select = 'tsx' и помечаем его кодом сети tc2
        networks_config = iter_config['EVENTS_CONFIGS']
        processed_dfs = []
        for net in networks_config:
            # Чтение метаданных и таблицы ОДИН раз для каждой сети
            df_raw = self.spark.table(net['table'])
            # 2. Быстрый фильтр (Pushdown Predicates) ДО парсинга JSON
            # Если таблица партиционирована по дате (например, event_date), ОБЯЗАТЕЛЬНО добавьте фильтр по партиции здесь!
            df_filtered = (
                df_raw
                .filter(
                    (F.col('evnt_datetime') >= dt_early) &
                    (F.col('evnt_datetime') < dt_end) &
                    (F.col('event_name').isin('**', '**', '**')) &
                    (F.col('prof_id').isNotNull())
                )
                # Отсекаем мусор строковым поиском ДО парсинга JSON (экономия 90%+ CPU)
                .filter(
                    (
                         (F.col('event_name').isin('##', '##')) & F.col('event_js').contains('"###"')
                    ) 
                    |
                    (
                         (
                             F.col('event_name') == '**'
                         ) 
                        & 
                        (
                             F.col('event_js').contains('"###"') |
                             F.col('event_js').contains(f'"###":')
                         )
                    )
                )
                .withColumn('user_id', F.col('prof_id').try_cast('bigint'))
                .filter(F.col('user_id').isNotNull())
                # Парсим JSON ровно один раз
                .withColumn('js', F.from_json(F.col('event_js'), json_schema))
            )
            # 3. Условия разметки стримов
            # СТРИМ 1: Основной просмотр
            cond_stream1 = (
                (F.col('evnt_datetime') >= dt_start) &
                (F.col('event_name').isin('**', '**')) &
                (F.coalesce(F.col('session_type'), F.lit('foreground')) == '**') &
                (F.col('js.screen_name') == '##') &
                (F.col('js.##') == 'false') &
                (F.col('js.subject') == '**') &
                (F.col('js.object') == '**')
            )
            # СТРИМ 2: Ранний тап (с 27 числа до 1 числа)
            cond_stream2 = (
                (F.col('evnt_datetime') < dt_start) &
                (F.col('event_name') == 'tap') &
                (F.col('js.btn_name') == '##')
            )
            # СТРИМ 3: Кросс-выбор (событие произошло в этой сети, но относится к партнерской)
            cond_stream3 = (
                (F.col('evnt_datetime') >= dt_start) &
                (F.col('event_name') == '**') &
                (F.col('js.##').isin(net['cr_json_val'])) &
                (F.col('js.btn_name').isin('**', '**'))
            )
            # 4. Проекция без лишних промежуточных union
            # Размечаем тип стрима
            df_classified = (
                df_filtered
                .withColumn(
                    'stream_type',
                    F.when(cond_stream1, F.lit(1))
                     .when(cond_stream2, F.lit(2))
                     .when(cond_stream3, F.lit(3))
                     .otherwise(None)
                )
                .filter(F.col('stream_type').isNotNull())
                .select(
                    F.col('user_id'),
                    # Присваиваем нужный code_tc
                    F.when(F.col('stream_type') == 3, F.lit(net['cr_code']))
                     .otherwise(F.lit(net['own_code'])).alias('code_tc'),
                    # Даты стримов
                    F.when(F.col('stream_type') == 1, F.col('evnt_datetime')).alias('basic_date'),
                    F.when(F.col('stream_type') == 2, F.col('evnt_datetime')).alias('early_ch_date'),
                    F.when((F.col('stream_type') == 3) & (F.col('js.btn_name') == '**'), F.col('evnt_datetime')).alias('cr_date_select'),
                    F.when((F.col('stream_type') == 3) & (F.col('js.btn_name') == '**'), F.col('evnt_datetime')).alias('cr_date_done')
                )
            )
            processed_dfs.append(df_classified)
        # 5. Итоговое объединение двух сетей (всего 1 unionByName вместо 5 union)
        users_app_events_dfs_red = processed_dfs[0].unionByName(processed_dfs[1])
        # Агрегация
        users_app_events = (
            users_app_events_dfs_red
            .groupBy("user_id","code_tc")
            .agg(
                F.min("basic_date").alias("min_basic_date"),
                F.min("early_ch_date").alias("min_early_ch_date"),
                F.min("cr_date_select").alias("min_cr_date_select"),
                F.min("cr_date_done").alias("min_cr_date_done")
            )
            .withColumns(
                {
                # минимальная дата для логики adhoc
                'min_evnt_datetime': F.least(
                    F.col("min_basic_date"),
                    F.col("min_early_ch_date"),
                    F.col("min_cr_date_select")
                )
                }
            )
        )
        
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('APP_EVENTS_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = users_app_events,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        users_app_events_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({
            'users_app_events_cdh': users_app_events_cdh
        })

    # ------------------------------------------------------------------------------------------
    # -- 1.4.2 USER_SOURCE_SESSIONS (VER)
    # ------------------------------------------------------------------------------------------
    """
        self.spark: текущая сессия
        period_start_date, period_end_date_nfd: дата фильтрации
        params: константа из P.TBL_METASTORE
        tools_lib: объект библиотеки 't' для чтения таблиц
        """
    @retry_step(attempts=3, delay=60)
    def load_app_metric_sess(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Начинаем чтение таблицы USER_SOURCE_SESSIONS для даты {iter_config['PERIOD_START_DATE']}")
        # - AppMetric
        users_app_sessions_dfs = []
        for table_name, code in iter_config['SESS_CONFIGS']:
            # получаем данные таблицы
            tbl_info_r = self.tools_lib.get_tbl_info(table_name, self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
            df = (
                self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
                .filter(
                    (F.col('session_st_datetime') >= iter_config['PERIOD_START_DATE']) &
                    (F.col('session_st_datetime') < iter_config['PERIOD_END_DATE_NFD'])
                )
                .select(
                    F.col('prof_id').try_cast("bigint").alias('user_id'),
                    F.lit(code).alias('code_tc'),
                    F.lit(1).alias('is_session')
                )
                .filter(
                    (F.col('user_id').isNotNull()) # т.к. у нас могли быть какие-то текст значения, после cast они ушли в null
                )
                .distinct()
            )
            users_app_sessions_dfs.append(df)
        # объединяем
        users_app_sessions = reduce(DataFrame.union, users_app_sessions_dfs)
        # добавляем события
        # -- таблица событий
        events_df = self.state.get('users_app_events_cdh').withColumn('is_events', F.lit(1))
        # -- объединенная таблица по сессиям и событиям
        events_sess = (
            users_app_sessions
            .unionByName(events_df, allowMissingColumns=True)
            .groupBy('code_tc', 'user_id')
            .agg(
                F.first(F.col('is_session'), ignorenulls=True).alias('is_session'),
                F.first(F.col('is_events'), ignorenulls=True).alias('is_events'),
                F.first(F.col('min_basic_date'), ignorenulls=True).alias('min_basic_date'),
                F.first(F.col('min_early_ch_date'), ignorenulls=True).alias('min_early_ch_date'),
                F.first(F.col('min_cr_date_select'), ignorenulls=True).alias('min_cr_date_select'),
                F.first(F.col('min_cr_date_done'), ignorenulls=True).alias('min_cr_date_done'),
                F.first(F.col('min_evnt_datetime'), ignorenulls=True).alias('min_evnt_datetime')
                )
            .withColumns(
                {
                    'is_app_used': F.lit(1),
                    'is_cr_viewed': F.when(F.col('min_cr_date_select').isNotNull(), F.lit(1)),
                    'is_cr_chosen': F.when(F.col('min_cr_date_done').isNotNull(), F.lit(1)),
                    'is_viewed': F.when(F.col('min_evnt_datetime').isNotNull(), F.lit(1))
                }
            )
        )
        # -- соединяем с таблицей персонализации
        user_source = (
            events_sess
            .join(
                self.state.get('prs_rec_uniq_cdh'),
                on = ['user_id','code_tc'],
                how = 'left'
            )
            .withColumns(
                {
                    'is_app_w_pers': F.when(
                         (F.col('is_pers') == 1),
                    F.lit(1)).otherwise(F.lit(0))
                }
            )
        )
        
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('USER_SOURCE_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = user_source,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        user_source_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({
            'user_source_cdh': user_source_cdh,
        })
        
    # ------------------------------------------------------------------------------------------
    # -- 1.5. MAT_GROUP_CATS (VER)
    # ------------------------------------------------------------------------------------------
    """
        self.spark: текущая сессия
        period_start_date, period_end_date_nfd: дата фильтрации
        params: константа из P.TBL_METASTORE
        tools_lib: объект библиотеки 't' для чтения таблиц
        """
    @retry_step(attempts=3, delay=60)
    def load_mat_group_cats(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Начинаем чтение таблицы MAT_GROUP_CATS")
        # получаем данные таблицы
        tbl_info_mgl = self.tools_lib.get_tbl_info('MAT_GROUP_LMX', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        tbl_info_mgc = self.tools_lib.get_tbl_info('MAT_GROUP_CDH', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # -- справочник
        material_group_cats_lk_lmx = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_mgl).filter(F.substring(F.col('##'), 1, 2) == 'ЛК').alias('mgl')
            .join(
                self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_mgc).alias('mg'),
                on = (F.col("mgl.material_group_rk") == F.col("mg.x_material_group_rk")),
                how = 'inner'
            )
            .filter(F.col('actual_flg') == 1)
            .select(
                F.lower(F.col('mgl.material_group_ext_id')).alias('src_category_rk'),
                F.col('mg.material_group_rk').alias('category_rk')
            )
        )
        # -- дополяем справочник
        material_group_cats_ref = (
            self.state.get('cat_hist_cdh').alias('h')
            .withColumnsRenamed({
                'fu_format_dk': 'code_tc',
                'fvrt_category_id':'src_category_rk',
            })
            .join( # добавляем названия, позиции, тип категории, флаги партнеров и промо
                material_group_cats_lk_lmx.alias('m'),
                on = 'src_category_rk',
                how = 'left'
            )
            .join( #
                self.state.get('prs_rec_cdh_partners').alias('p'),
                on = 'src_category_rk',
                how = 'left'
            )
            .select(
                F.col('h.code_tc'),
                F.col('h.src_category_rk'),
                F.col('m.category_rk'),
                F.col('h.fvrt_category_nm').alias('group_name'),
                F.col('h.pos'),
                F.col('h.category_type'),
                F.coalesce(F.col('p.is_cat_partner'), F.col('h.is_cat_partner')).alias('is_cat_partner'),
                F.col('h.is_cat_promo'),
                F.col('h.secret_flg'),
                F.col('h.is_secret_lk'),
                F.col('h.cb_virtual_def'),
                F.to_date(F.col('h.start_date')).alias('start_date')
            )
        )
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('MAT_GROUP_CATS_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = material_group_cats_ref,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем 
        mat_group_cats_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({'mat_group_cats_cdh':mat_group_cats_cdh})

    # ------------------------------------------------------------------------------------------
    # -- 1.6. CARDS_CHD_user_id (STAT)
    # ------------------------------------------------------------------------------------------
    """
        self.spark: текущая сессия
        period_start_date, period_end_date_nfd: дата фильтрации
        params: константа из P.TBL_METASTORE
        tools_lib: объект библиотеки 't' для чтения таблиц
        """
    @retry_step(attempts=3, delay=60)
    def load_chd_user_id(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Начинаем чтение таблицы CARDS_CHD_user_id")
        # получаем данные таблицы
        tbl_info_r = self.tools_lib.get_tbl_info('USER_user_id', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # оконки
        w_user_id = Window.partitionBy("user_id").orderBy(F.col("vld_to_dttm").desc_nulls_last())
        w_chd = Window.partitionBy("cardholder_rk").orderBy(
            F.col("vld_to_dttm").desc(), # т.к. может быть у двух 5999 дата, смотрим ещё по vld_from
            F.col("vld_from_dttm").asc()
        )
        # оставляем только последние версии user_id
        dedup_user_id = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
            .filter(F.col("cardholder_rk").isNotNull())
            .select(
                "cardholder_rk",
                "user_id",
                "vld_to_dttm",
                "vld_from_dttm",
                F.row_number().over(w_user_id).alias("rn_user_id")
            )
        )
        # оставляем только 1 кардхолдер на 1 user_id, оставляем тот, который позже начал действовать по user_id
        dedup_chd = (
            dedup_user_id
            .filter(F.col("rn_user_id") == 1)
            .select(
                "cardholder_rk",
                F.col("user_id").try_cast("bigint").alias("user_id"),
                F.row_number().over(w_chd).alias("rn_chd")
            )
        )
        # финальная фильтрация
        chd_user_id = (
            dedup_chd
            .filter(
                F.col("rn_chd") == 1
            )
            .select(
                "cardholder_rk",
                "user_id"
            )
        )
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('CHD_user_id_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = chd_user_id,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем 
        chd_user_id_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({'chd_user_id_cdh':chd_user_id_cdh})

        
    # ------------------------------------------------------------------------------------------
    # -- 1.7. CARDS_user_id (STAT)
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_cards_user_id(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Начинаем чтение таблицы CARDS_user_id для даты {iter_config['LAST_VERSION_DATETIME']}")
        # получаем данные таблицы
        tbl_info_r = self.tools_lib.get_tbl_info('CARDS', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # таблица
        cards_user_id = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
            .filter(
                (F.col('vld_to_dttm') == iter_config['LAST_VERSION_DATETIME']) &
                (F.col('delete_flg') == 0)
            )
            .select(
                'user_card_no',
                'card_rk',
                'cardholder_rk'
            )
            .join(
                self.state.get('chd_user_id_cdh'),
                on = 'cardholder_rk',
                how = 'inner'
            )
            .select(
                'user_card_no',
                'card_rk',
                'user_id'
            )
            .distinct()
            .orderBy('user_card_no')
        )
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('CARDS_user_id_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = cards_user_id,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        cards_user_id_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({'cards_user_id_cdh':cards_user_id_cdh})

    # ------------------------------------------------------------------------------------------
    # -- 1.8.CHOSEN_CATEGORY (VER)
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_chosen_cats_w_user_id(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Начинаем чтение таблицы CHOSEN_CATEGORY для даты {iter_config['LAST_VERSION_DATETIME']}")
        # оконки
        window_spec = Window.partitionBy('category_type_code', 'cardholder_rk') # для подсчета количества выбранных категорий у пользователя
        # получаем данные таблицы
        tbl_info_r = self.tools_lib.get_tbl_info('CHOSEN_CATEGORY', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # основная выгрузка + оконка
        chosen_cats_w_user_id = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r).alias('cc')
            .filter(
                F.col('start_dttm').between(iter_config['PERIOD_START_DATE'], iter_config['PERIOD_END_DATE']) &
                (F.col('actual_flg') == 1)
            )
            .join( # обогощаем выбранные категории user_id
                self.state.get('chd_user_id_cdh').alias('x'),
                on='cardholder_rk',
                how='left'
            )
            .join(
                self.state.get('cat_hist_secret').alias('hs'),
                on = (F.col('cc.category_ext_id') == F.col('hs.src_category_rk')),
                how = 'left'
            )
            .withColumns({ # добавляем количество выбранных категорий
                'chosen_cats_cnt': F.count(F.col('cc.category_rk')).over(window_spec),
                'is_cat_chosen': F.lit(1)
            })
            .select(
                'cc.category_type_code',
                'x.user_id',
                'cc.cardholder_rk',
                'cc.category_rk',
                F.col('cc.category_ext_id').alias('src_category_rk'),
                'cc.start_dttm',
                'chosen_cats_cnt',
                'is_cat_chosen',
                'is_secret_lk'
            )
            .distinct() #добавил 07.05.2026 т.к. в 2025 году обнаружились дубли, будет исправляться в карточке
        )
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('CHOSEN_CATEGORY', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = chosen_cats_w_user_id,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        chosen_cats_w_user_id_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({'chosen_cats_w_user_id_cdh':chosen_cats_w_user_id_cdh})

    # ------------------------------------------------------------------------------------------
    # -- 1.9. STORE_UNIT (STAT)
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_store_unit(self, iter_config):
        self.logger.info(f"Собираем таблицу STORE для даты {iter_config['LAST_VERSION_DATETIME']}")
        # получаем данные таблицы
        tbl_info_st = self.tools_lib.get_tbl_info('STORE', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        store_unit = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_st)
            .filter(
                (F.col('vld_to_dttm') == '5999-01-01 00:00:00.000') &
                (F.col('fu_format_dk').isin('TC1', 'TC2'))
            )
            .select(
                'store_rk',
                'city_generated_nm',
                'fu_format_dk',
                'fu_rk',
                'territory_dk',
                'territory_nm',
                'division_dk',
                'division_nm',
                F.coalesce('territory_dk', 'division_dk').alias('terr_div_dk'),
                F.coalesce('territory_nm', 'division_nm').alias('terr_div_nm'),
                'timezone_utc_code'
            )
        )
        # объединенный справочник 
        self.logger.info(f"Собираем таблицу STORE_UNIT для даты {iter_config['LAST_VERSION_DATETIME']}")
        store_unit = self.tools_lib.safe_persist((
            store_unit
        ), 'store_unit')
        # возвращаем все датафреймы
       self.state.update({'store_unit':store_unit})

    # ------------------------------------------------------------------------------------------
    # -- 1.10. MAIN_STORE (STAT)
    # ------------------------------------------------------------------------------------------
    """
        self.spark: текущая сессия
        period_start_date, period_end_date_nfd: дата фильтрации
        params: константа из P.TBL_METASTORE
        tools_lib: объект библиотеки 't' для чтения таблиц
        """
    @retry_step(attempts=3, delay=60)
    def load_main_store(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Собираем таблицу MAIN_STORE")
        # оконная по последней версии, смотрим всех т.к. если магазин не изменится, а изменится только дата последнего чека, то vld_from_dttm останется прежним
        w_spec = Window.partitionBy('user_id').orderBy(F.col('vld_from_dttm').desc(), F.col('receipt_last_dt').desc())
        # получаем данные таблицы
        tbl_info_r = self.tools_lib.get_tbl_info('MAIN_STORE', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # справочника для перебора
        tc_configs = [
            ('main_store_tc1_rk', self.params.TC_PARAMS['tc1']['tc_code']),
            ('main_store_tc2_rk', self.params.TC_PARAMS['tc2']['tc_code'])
        ]
        main_store_dfs = []
        for col_name, code in tc_configs:
            df = (
                self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
                .filter(
                    (F.col('actual_flg') == 1) &
                    (F.col(col_name).isNotNull())
                )
                .withColumnRenamed(
                    col_name, 'store_rk'
                )
                .join( # добавляем территории
                    F.broadcast(self.state.get('store_unit')),
                    on = 'store_rk',
                    how = 'inner'
                )
                .join( # добавялем user_id
                    self.state.get('chd_user_id_cdh'),
                    on = 'cardholder_rk',
                    how = 'left'
                )
                .filter( # убираем неопределившихся
                    F.col('user_id').isNotNull()
                )
                .select(
                    F.lit(code).alias('code_tc'),
                    'user_id',
                    'terr_div_dk',
                    'vld_from_dttm',
                    'receipt_last_dt',
                    F.row_number().over(w_spec).alias('rn')
                )
                .filter( # оставляем только 1
                    F.col('rn') == 1
                )
                .select(
                    'code_tc',
                    'user_id',
                    'terr_div_dk'
                )
            )
            main_store_dfs.append(df)
        # объединяем
        main_store = reduce(DataFrame.union, main_store_dfs)
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('MAIN_STORE', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = main_store,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        main_store_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({'main_store_cdh':main_store_cdh})

        
    # ------------------------------------------------------------------------------------------
    # 2. DYNAMIC TABLES
    # ------------------------------------------------------------------------------------------
    # -- 2.1. mat_group_cats_cdh_fltr
    # ------------------------------------------------------------------------------------------
    """
        self.spark: текущая сессия
        period_start_date: дата фильтрации
        tools_lib: объект библиотеки 't' для чтения таблиц
        """
    @retry_step(attempts=3, delay=60)
    def load_mat_group_cats_cdh_fltr(self, iter_config):
        self.logger.info(f"Собираем таблицу mat_group_cats_cdh_fltr для даты {iter_config['PERIOD_START_DATE']}")
        #
        mat_group_cats_cdh_fltr = self.tools_lib.safe_persist((
            self.state.get('mat_group_cats_cdh')
            .filter(
                (F.col('code_tc') == iter_config['TC_CODE']) &
                (F.col('start_date') == iter_config['PERIOD_START_DATE'])
            )
        ), 'mat_group_cats_cdh_fltr')
        # возвращаем все датафреймы
        self.state.update({'mat_group_cats_cdh_fltr':mat_group_cats_cdh_fltr})

    # ------------------------------------------------------------------------------------------
    # -- 2.2. mat_group_key_clean_names
    # ------------------------------------------------------------------------------------------
    """
        self.spark: текущая сессия
        tools_lib: объект библиотеки 't' для чтения таблиц
        """
    @retry_step(attempts=3, delay=60)
    def load_mat_group_key_clean_names(self, iter_config):
        self.logger.info(f"Собираем таблицу mat_group_key_clean_names")
        # полный справочник по уникальным ключами и наименованиям к ним
        # -- строка для прочего
        misc_rows = [
            (iter_config['TC_CODE'], iter_config['NIL_UUID_36'], iter_config['NIL_UUID_32'], 'Прочее',0,0,0,0,0)
        ]
        # -- DataFrame из списка
        misc_df = self.spark.createDataFrame(misc_rows, [
            'code_tc', 'src_category_rk', 'category_rk', 'group_name','is_cat_promo','is_cat_partner','secret_flg','is_secret_lk','cb_virtual_def'
            ])
        # -- итоговый справочник
        mat_group_key_clean_names = self.tools_lib.safe_persist((
            self.state.get('mat_group_cats_cdh_fltr')
            .select(
                'code_tc',
                'src_category_rk',
                'category_rk',
                'group_name',
                'is_cat_promo',
                'is_cat_partner',
                'secret_flg',
                'is_secret_lk',
                'cb_virtual_def'
            )
            .distinct()
            # накидываем прочий справочник
            .union(misc_df)
        ), 'mat_group_key_clean_names')
        # возвращаем все датафреймы
        self.state.update({'mat_group_key_clean_names':mat_group_key_clean_names})

    # ------------------------------------------------------------------------------------------
    # -- 2.3. chosen_cats_w_user_id_fltr
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_chosen_cats_w_user_id_fltr(self, iter_config):
        self.logger.info(f"Собираем таблицы chosen_cats_w_user_id")
        # проверяем, чтобы на 1 user_id было 1 кхд, их мало, проще отсеять
        chosen_cats_duplicates = (
            self.state.get('chosen_cats_w_user_id_cdh')
            .groupBy('user_id')
            .agg(
                F.countDistinct('cardholder_rk').alias('chd_on_one_user_id_cnt')
            )
            .filter(
                F.col('chd_on_one_user_id_cnt') == F.lit(1)
            )
        )
        # отфильтрованное по сети
        chosen_cats_w_user_id_cdh_fltr = (
            self.state.get('chosen_cats_w_user_id_cdh').alias('cc')
            .join( # убираем user_id у кого было по 2 кхд
                chosen_cats_duplicates,
                on = 'user_id',
                how = 'inner'
            )
            .filter(
                (F.col('category_type_code') == iter_config['FC_CODE']) & 
                (F.col('user_id').isNotNull())
            )
        )

        # уникальные
        chosen_cats_w_user_id_uniq = (
            chosen_cats_w_user_id_cdh_fltr
            .select(
                'user_id',
                'chosen_cats_cnt',
                F.lit(1).alias('is_chd_chosen'),
            )
            .distinct()
        )
        
        # user_id с секретными ЛК
        chosen_user_id_w_secret_lk_uniq = (
            chosen_cats_w_user_id_cdh_fltr
            .filter(
                F.col('is_secret_lk') == 1
            )
            .select(
                'user_id',
                'src_category_rk'
            )
            .distinct()
        )
        # проверка, что группы распределены корректно и нет пустых
        chosen_cats_w_user_id_cdh_fltr.filter(F.col('src_category_rk').isNull()).count()
        # возвращаем все датафреймы
        self.state.update({
            'chosen_cats_w_user_id_cdh_fltr':chosen_cats_w_user_id_cdh_fltr,
            'chosen_cats_w_user_id_uniq':chosen_cats_w_user_id_uniq,
            'chosen_user_id_w_secret_lk_uniq': chosen_user_id_w_secret_lk_uniq
            }
    )
        
    # ------------------------------------------------------------------------------------------
    # -- 2.4. app_metrics
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_app_metrics_fltr(self, iter_config):
        # ТАБЛИЦА СЕССИЙ
        self.logger.info(f"Собираем таблицы user_source_cdh_fltr")
        # с сессией в МП
        user_source_cdh_fltr = ( # 4 РАЗА
            self.state.get('user_source_cdh')
            .filter(
                (F.col('code_tc') == iter_config['TC_CODE'])
            )
        )
        # возвращаем все датафреймы
        self.state.update({
            'user_source_cdh_fltr':user_source_cdh_fltr
            }
        )
        
    # ------------------------------------------------------------------------------------------
    # -- 2.5. default_categories
    # Справочник базовых дефолтных категорий
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_default_categories(self):
        self.logger.info(f"Собираем таблицы categories_def")
        # составляем список дефолтных категорий (дефолт+партнеры)
        categories_def = self.tools_lib.safe_persist((
           self.state.get('mat_group_cats_cdh_fltr')
            .filter(
                (F.col('pos') > 0)
            )
            .select(
                'src_category_rk',
                'pos',
                'category_type',
                'cb_virtual_def'
            )
        ), 'categories_def')

        # только дефолтные категории, для определения находится ли дефолтная категория в персонализации
        categories_def_only = self.tools_lib.safe_persist((
            categories_def
            .filter(F.col('category_type') == 'default')
            .select('src_category_rk')
            .distinct()
        ), 'categories_def_only')
        # возвращаем все датафреймы
        self.state.update({
            'categories_def':categories_def,
            'categories_def_only':categories_def_only
            }
        )

    # ------------------------------------------------------------------------------------------
    # -- slk_users
    # Список участников СЛК
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_slk_users(self, iter_config):
        self.logger.info(f"Собираем таблицы slk_users")
        # -- вспомогательное
        dt_col = F.to_date(F.substring(F.col("timestamp"), 1, 10))
        value_parts = F.split(F.col("value"), r"\|")
        prize_id_col = F.get(value_parts, 0)
        CLAIM_LIST = ["##", "##"]
        REF_SLK = 'cdh_sndb_##'
        # -- меппинг
        mapping_df = self.spark.createDataFrame([['tc1', 'TC1'], ['tc2', 'TC2']], ['tc_code', 'code_tc'])
        # -- получаем данные таблицы
        tbl_info_r = self.tools_lib.get_tbl_info('GAME_PLATFORM', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # -- основная таблица
        game_platform_df = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
            # Фильтрация (WHERE)
            .filter(
                dt_col.between(iter_config['PERIOD_EARLY_CHOSEN'], iter_config['PERIOD_END_DATE']) &
                (F.col("game_id") == "secretlk") &
                (F.col("action").isin(CLAIM_LIST))
            )
            # доп колонки
            .withColumns({
                "start_date": F.date_trunc('month', dt_col),
                "tc_code": F.substring_index(F.col("action"), "_", -1),
                "user_id": F.regexp_replace(F.col("player_id"), "[^0-9]", ""),
                "prize_id": prize_id_col,
            })
            .join( # меппинг
                self.spark.table(REF_SLK).select('prize_id','month_dt'),
                on = 'prize_id',
                how = 'left'
            )
            # добавляем код сети
            .join(
                mapping_df,
                on = 'tc_code',
                how = 'inner'
            )
            .filter( # фильтруемся по месяцу к которому относятся призы по меппингу
                (F.col("month_dt") == iter_config['PERIOD_START_DATE']) &
                (F.col('code_tc') == iter_config['TC_CODE'])
            )
            .select(
                #'start_date',
                #'code_tc',
                'user_id',
                F.lit(1).alias('is_slk_user')
            )
            .distinct()
        )
        # возвращаем все датафреймы
        self.state.update({
            'game_platform_df': game_platform_df
            }
        )
        
    # ------------------------------------------------------------------------------------------
    # -- 2.6.1. all_users_manual
    # Ручное распределение дефолта и кто был онлайн (пропускаем если уже распределены)
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_all_users_manual(self, iter_config, is_reload: bool = False):
        self.logger.info(f"Собираем таблицы all_users_manual")
        
       # БЛОК ПОЧИЩЕН

    # ------------------------------------------------------------------------------------------
    # -- 2.7. main_store_fltr
    # Справочник любимых магазинов
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_main_store_fltr (self, iter_config):
        self.logger.info(f"Собираем таблицы main_store_tc")
        # фильтруем таблицу store_unit для отсечения в других таблицах только магазинов 1 сети
        store_unit_fltr = (
            self.state.get('store_unit')
            .filter(
                F.col('fu_format_dk') == iter_config['TC_CODE']
            )
            .select(
                'store_rk',
                'terr_div_dk',
                F.regexp_replace('terr_div_nm', "Дивизион ", "").alias('terr_div_nm')
            )
        )

        # уникальные территории, для джоина
        terr_div_uniq = (
            store_unit_fltr
            .select(
                'terr_div_dk',
                F.regexp_replace('terr_div_nm', "Дивизион ", "").alias('terr_div_nm')
            )
            .distinct()
        )
        
        # 
        main_store_fltr = (
            self.state.get('main_store_cdh')
            .filter(F.col('code_tc') == iter_config['TC_CODE'])
        )
        # проверка на отсутствие дубликатов
        main_store_fltr_check = (
            main_store_fltr
            .agg(
                F.countDistinct('user_id').alias('user_id_cnt'),
                F.count('*').alias('total_cnt')
            )
            .withColumn(
                'diff', F.col('total_cnt') - F.col('user_id_cnt')
            )
        )
        # количество дубликатов
        main_store_check = main_store_fltr_check.select("diff").first()[0]

        # если дубликаты есть, то удаляем, сделано в целом для подсветки кейсов
        self.logger.info(f'-- количество дубликатов - {main_store_check}')
        if main_store_check > 0:
            main_store_fltr = main_store_fltr.dropDuplicates(['user_id'])
            self.logger.info(f'-- очищено {main_store_check} явных дубликата')
            
        # возвращаем все датафреймы
        self.state.update({
            'store_unit_fltr':store_unit_fltr,
            'terr_div_uniq': terr_div_uniq,
            'main_store_fltr': main_store_fltr
            }
        )
            
    # ------------------------------------------------------------------------------------------
    # -- 2.8. Points
    # Баллы лояльности
    # ------------------------------------------------------------------------------------------
    ## ЧАСТЬ ДАННЫХ ОЧИЩЕНО
        
        # итоговая таблица
        fk_points_rub = (
            loyalty_purchase_data
            .join(# соединяем с покупкам чтобы забрать чеки
                fk_points_by_items.alias('f'),
                on = ['purchase_rk','purchase_dt'],
                how = 'inner'
            )
            .filter(
                F.col('card_rk').isNotNull()
            )
            .groupBy(
                'receipt_rk',
                'receipt_dt',
                'cardholder_rk',
                'card_rk',
                F.col('material_rk').alias('item_rk'),
            )
            .agg(
                F.sum(F.col('loyalty_point_rub_amt')).alias('loyalty_point_rub')
            )
            # переводим в бинарный тип 16бит для эконом
            .withColumns({
                'receipt_rk': F.unhex(F.col('receipt_rk')),
                'item_rk': F.unhex(F.col('item_rk'))
            })
        )
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('PURCHASE_MAT_POINTS_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = fk_points_rub,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        fk_points_rub_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)

        # возвращаем все датафреймы
        self.state.update({
            'fk_points_rub_cdh': fk_points_rub_cdh,
            'loyalty_purchase_txn_qr_ref': loyalty_purchase_txn_qr_ref
            }
        )

    # ------------------------------------------------------------------------------------------
    # -- 2.9.1 Receipts
    # Чеки (чистые)
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_receipts (self, iter_config, is_reload: bool = False):
        self.logger.info(f"Собираем таблицы Receipts")
        # - заголовки чеков
        tbl_info_r = self.tools_lib.get_tbl_info('RECEIPTS', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # - приведение к московскому времени
        msk_tzc = 3
        msk_dttm = F.col('receipt_start_dttm') + F.make_interval(
            hours = F.lit(msk_tzc) - F.coalesce(F.col('timezone_utc_code'), F.lit(msk_tzc)).cast('int')
        )
        # получаем данные таблицы
        receipts = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r)
            .join(
                self.state.get('store_unit').select('store_rk','timezone_utc_code'),
                on = 'store_rk',
                how = 'left'
            )
            .withColumns({
                'receipt_start_dttm_msk': F.coalesce(msk_dttm, F.col('receipt_start_dttm')),
                'receipt_start_dt_msk': F.date_trunc('DD', F.coalesce(msk_dttm, F.col('receipt_start_dttm')))
            })
            .filter(
                ## ЧАСТЬ ДАННЫХ ОЧИЩЕНО
            )
            .withColumnRenamed(
                'receipt_online_flg','is_receipt_online'
            )
            .select(
                'receipt_rk',
                'receipt_dt',
                'receipt_start_dttm_msk',
                'receipt_start_dt_msk',
                'user_card_no',
                'is_receipt_online',
                F.trunc("receipt_start_dt_msk", "month").alias("start_date")
            )
            # переводим в бинарный тип 16бит для эконом
            .withColumn('receipt_rk', F.unhex(F.col('receipt_rk')))
        )
        # - позиции чеков
        tbl_info_ri = self.tools_lib.get_tbl_info('RECEIPTS_ITEMS', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        # получаем данные таблицы
        receipts_items = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_ri)
            .filter(
                ## ЧАСТЬ ДАННЫХ ОЧИЩЕНО
            )
            .withColumn( # добавляем признак промо
                'is_promo',
                F.when(
                    (F.col('№№') == 1) | (F.col('№№') == 1),
                    F.lit(1)
                ).otherwise(F.lit(0))
            )
            .select(
                'receipt_rk',
                'receipt_dt',
                'item_rk',
                'trnvr_vat_rub_amt',
                'mrgn_amt',
                'trnvr_base_uom_amt',
                F.when(F.col('is_promo') == 1, F.col('trnvr_vat_rub_amt')).alias('trnvr_promo_vat_rub_amt')
            )
            # переводим в бинарный тип 16бит для эконом
            .withColumns({
                'receipt_rk': F.unhex(F.col('receipt_rk')),
                'item_rk': F.unhex(F.col('item_rk'))
            })
        )
        # - объединение заголовкой и позиций
        receipts_w_items = (
            receipts_items
            .join( # соединяем заголовки чеков
                receipts,
                on=['receipt_rk','receipt_dt'],
                how='inner'
            )
        )
        # - обогощаем данныем
        receipts_w_items_agg = (
            receipts_w_items
            .groupBy(
                'receipt_rk',
                'receipt_start_dt_msk',
                'receipt_start_dttm_msk',
                'user_card_no',
                'item_rk',
                'is_receipt_online'
            )
            .agg(
                F.sum(F.col('trnvr_vat_rub_amt')).alias('trnvr_vat_rub_amt'),
               F.sum(F.col('mrgn_amt')).alias('mrgn_amt'),
                F.sum(F.col('trnvr_base_uom_amt')).alias('trnvr_base_uom_amt'),
                F.sum(F.col('trnvr_promo_vat_rub_amt')).alias('trnvr_promo_vat_rub_amt')
            )
            .withColumnsRenamed({
                'receipt_start_dt_msk': 'receipt_dt',
                'receipt_start_dttm_msk': 'receipt_start_dttm'
            })
        )
        # запись в песочницу
        # -- инфа по таблице
        tbl_info_w = self.tools_lib.get_tbl_info('RECEIPTS_W_ITEMS_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = receipts_w_items_agg,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        receipts_w_items_agg_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # возвращаем все датафреймы
        self.state.update({
            'receipts': receipts,
            'receipts_items,': receipts_items,
            'receipts_w_items_agg_cdh': receipts_w_items_agg_cdh
            }
        )
    # ------------------------------------------------------------------------------------------
    # -- 2.9.2 Enriched receipts 
    # Чеки обогащенные
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_enriched_receipts (self, iter_config):
        self.logger.info(f"Собираем таблицы Enriched receipts")
        # обогощаем таблицу новыми данными
        # - user_id
        receipts_w_items_w_user_id = (
            self.state.get('receipts_w_items_agg_cdh')
            .join(# добавляем user_id
                self.state.get('cards_user_id_cdh'),
                on = 'user_card_no',
                how = 'left'
            )
            .filter(# убираем строки без неопределенных user_id
                F.col('user_id').isNotNull()
            )
        )
        # - просмотр страницы ЛК, баллы
        receipts_w_items_enriched = (
            receipts_w_items_w_user_id.alias('i')
            .join( # добавляем баллы
                self.state.get('fk_points_rub_cdh').alias('p'),
                on = ['receipt_rk','item_rk'],
                how = 'left'
            )
            .join(
                self.state.get('loyalty_purchase_txn_qr_ref').alias('qr'),
                on = ['receipt_rk'],
                how = 'left'
            )
            .withColumns({ # условные столбцы
                'trnvr_points_vat_rub_amt': F.when(F.col('p.receipt_rk').isNotNull(), F.col('i.trnvr_vat_rub_amt')).otherwise(F.lit(0)), 
                'is_qr_scan_type': F.coalesce(F.col('qr.is_qr_scan_type'),F.lit(0)) # 
            })
            .select(
                'i.receipt_rk',
                'i.receipt_dt',
                'i.receipt_start_dttm',
                'i.user_id',
                'i.user_card_no',
                'i.item_rk',
                'i.is_receipt_online',
                'i.trnvr_vat_rub_amt',
                'i.mrgn_amt',
                'i.trnvr_base_uom_amt',
                'i.trnvr_promo_vat_rub_amt',
                'p.loyalty_point_rub',
                'trnvr_points_vat_rub_amt',
                'is_qr_scan_type'
            )
        )

        # - агрегируем до item_rk
        receipts_w_items_enriched_agg_points = (
            receipts_w_items_enriched
            .groupBy(
                F.trunc(F.col("receipt_dt"), "MM").alias('start_date'),
                'user_id',
                #'card_rk',
                'item_rk',
                'is_receipt_online', 
                'is_qr_scan_type' # 
            )
            .agg(
                F.sum('trnvr_vat_rub_amt').alias('rto'),
                F.sum('trnvr_promo_vat_rub_amt').alias('rto_promo'),
                F.sum('trnvr_points_vat_rub_amt').alias('rto_points'),
                F.sum('mrgn_amt').alias('mrgn'),
                F.sum('trnvr_base_uom_amt').alias('amt'),
                F.sum('loyalty_point_rub').alias('points_earn')
            )
        )

        # возвращаем все датафреймы
        self.state.update({
            'receipts_w_items_w_user_id': receipts_w_items_w_user_id,
            'receipts_w_items_enriched': receipts_w_items_enriched,
            'receipts_w_items_enriched_agg_points': receipts_w_items_enriched_agg_points
            }
        )
        
    # ------------------------------------------------------------------------------------------
    # -- 2.10. all_users_w_main_reg
    # Все пользователи со справочником любимых магазинов
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_all_users_w_main_reg (self, iter_config, is_reload: bool = False):
        self.logger.info(f"Собираем таблицы all_users_w_main_reg")
        # - соединяем всех пользователей со справочником любимых магазинов
        all_users_w_main_reg = (
            self.state.get('all_users_categories_final_cdh_user_id_uniq').alias('u')
            .join( 
                self.state.get('main_store_fltr').alias('ms'),
                on = 'user_id',
                how = 'left'
            )
            .join(# добавляем названия (делаем сейчас, чтобы не загружать в начале все названия)
                F.broadcast(self.state.get('terr_div_uniq')).alias('su'),
                on = 'terr_div_dk',
                how = 'left'
            )
            # ДОБАВИТЬ ДЖОИН ПО РЕГИОНУ И ВЫВЕСТИ СРАЗУ НАЗВАНИЯ
            .select(
                'u.user_id',
                F.coalesce(F.col('ms.terr_div_dk'),F.lit(iter_config['UNDEFINED_ENG'])).alias('terr_div_dk'), # ВЫНЕСТИ В ПЕРЕМЕННУЮ
                F.coalesce(F.col('su.terr_div_nm'),F.lit(iter_config['UNDEFINED_RUS'])).alias('terr_div_nm') # ВЫНЕСТИ В ПЕРЕМЕННУЮ
            )
        )
        # запись в песочницу
        tbl_info_w = self.tools_lib.get_tbl_info('REF_MAIN_REG_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger, 
            df = all_users_w_main_reg,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )
        # читаем
        all_users_w_main_reg_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        # проверка отсутствия пустых значений по территории
        null_count = all_users_w_main_reg_cdh.filter(F.col('terr_div_dk').isNull()).count()
        if null_count > 0:
            self.logger.warning(f"ВНИМАНИЕ: Найдено {null_count} строк с NULL в terr_div_dk")
        # возвращаем все датафреймы
        self.state.update({
            'all_users_w_main_reg_cdh': all_users_w_main_reg_cdh,
            }
        )
    # ------------------------------------------------------------------------------------------
    # -- 2.11. lib_w_plu_user_id SE
    # Справочник приоритезации позиций в ЛК и распределение позиций в чеках по приоритетности категорий
    # ------------------------------------------------------------------------------------------

    @retry_step(attempts=3, delay=60)
    def load_lib_w_plu_user_id_se (self, iter_config, is_reload: bool = False):
        self.logger.info(f"Собираем таблицы lib_w_plu_user_id SE")
        # -- чеки
        receipts = self.state.get("receipts_w_items_enriched")
        # -- товары из чеков
        receipts_active_materials = (
            receipts
            .select(
                F.col("item_rk").alias('material_rk')
            ).distinct()
        )
        # -- справочник товаров
        tbl_info_r = self.tools_lib.get_tbl_info('MATERIAL_FVRT_CATEGORY', self.logger, 'CDH', iter_config, self.params.TBL_METASTORE)
        mat_fvrt_cat = (
            self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_r).alias('m')
            .filter(
                (F.col('fu_format_dk') == iter_config['TC_CODE']) &
                (F.col('vld_from_dttm') < iter_config['PERIOD_END_DATE_NFD']) & 
                (F.col('vld_to_dttm') >= iter_config['PERIOD_START_DATE']) & 
                (F.col('delete_flg') == 0)
            )
            # переводим в бинарный тип 16бит для эконом
            .withColumns({
                'material_rk_hex': F.unhex(F.col('material_rk'))
            })
            .join(
                receipts_active_materials.alias('ram'), 
                on=(F.col("ram.material_rk") == F.col("material_rk_hex")), 
                how="left_semi"
            )
            .select(
                F.col('material_rk_hex').alias('item_rk'),
                F.col('m.category_ext_id').alias('src_category_rk'),
                F.col('m.category_rk'),
                F.col('vld_from_dttm'),
                F.col('vld_to_dttm')
            )
            .distinct()
        )
        # -- фильтруем справочник по фактическим позициям
        mat_fvrt_cat_filtered = (
            mat_fvrt_cat
            .join( # фильтруем только те категории, которые присутствуют в отчетном месяце
                F.broadcast(self.state.get('mat_group_cats_cdh_fltr')).alias('mg'),
                on='category_rk',
                how='left_semi'
            )
        )
        # -- таблица всех пользователей за месяц
        user_lib_clean = (
            self.state.get("all_users_categories_final_cdh")
            .select(
                "user_id",
                #"cardholder_rk",
                "src_category_rk",
                "pos",
                "start_dttm",
                "is_cat_chosen"
            )
        )
        # -- чековые данные, расставляем все категории, которые относятся к каждому товару на отчетный период
        receipts_with_cats = (
            receipts.alias("r")
            .join(
                F.broadcast(mat_fvrt_cat_filtered).alias("m"),
                on=(
                    (F.col("r.item_rk") == F.col("m.item_rk")) &
                    (F.col("r.receipt_start_dttm") >= F.col("m.vld_from_dttm")) &
                    (F.col("r.receipt_start_dttm") <F.col("m.vld_to_dttm"))
                ),
                how="left",
            )
            .select(
                "r.*",
                F.col("m.src_category_rk").alias("cand_src_category_rk"),
                F.when(F.col("m.src_category_rk").isNotNull(), F.col('trnvr_vat_rub_amt')).alias('trnvr_lk_vat_rub_amt') # РТО по любимой категории, не по начислениям
            )
        )
        # -- добавляем данные по выбору ЛК
        receipts_with_cats_prep_for_rating = (
            receipts_with_cats.alias("rc")
            .join( # оставляем только рассматриваемую базу
                user_lib_clean.alias("ulc_semi"),
                on=(
                    F.col("rc.user_id") == F.col("ulc_semi.user_id")
                ),
                how="left_semi"
            )
            .join(
                user_lib_clean.alias("ulc"),
                on=(
                    (F.col("rc.user_id") == F.col("ulc.user_id")) &
                    (F.col("rc.cand_src_category_rk") == F.col("ulc.src_category_rk"))
                ),
                how="left",
            )
            .withColumn('is_lib', F.when(F.col('ulc.user_id').isNotNull(), F.lit(1)).otherwise(F.lit(0))) # если категория была в списке 20 доступных, это библиотека ЛК пользователя
            .withColumn("is_cat_chosen", F.coalesce(F.col("ulc.is_cat_chosen"), F.lit(0))) # если он выбирал её
            .withColumn(
                "is_active_category_at_txn", # флаг действия ЛК во время запуска чека
                F.when(
                    (F.col("is_cat_chosen") == 1) & # категория выбрана
                    (F.col("ulc.start_dttm") <= F.col("rc.receipt_start_dttm")), # дата активации категории меньше даты старта чека (внимание, поменять на дату окончания чека)
                    F.lit(1),
                ).otherwise(F.lit(0)),
            )
        )
        # -- оконка, проверяем по каждому товару, если действовала ЛК > на момент чека 
        w_lk_pos = Window.partitionBy("receipt_rk", "item_rk").orderBy(
            F.col("is_lib").desc(), # приоритет будет отдан категории из списка библиотеки пользователя
            F.col("is_active_category_at_txn").desc(), # действующая категория на момент чека
            F.col("ulc.pos").asc_nulls_last(), # позиция категории
        )
        # -- фильтруем по оконке, оставляем только то что сработает первее
        base_cols = [f"rc.{c}" for c in receipts.columns]
        receipts_with_cats_result = (
            receipts_with_cats_prep_for_rating
            .withColumn(# расстановка приоритетов
                "_rn", F.row_number().over(w_lk_pos)
            )
            .filter(F.col("_rn") == 1)
            .select(
                *[F.col(c) for c in base_cols],
                F.col('is_lib'),
                F.when( # если категория попадает в библиотеку пользователя, ставим категорию, если нет, то неопределенную
                    F.col("is_lib") == 1, 
                    F.col("cand_src_category_rk")
                ).otherwise(iter_config['NIL_UUID_36']).alias("src_category_rk"),
                F.col("is_active_category_at_txn") # действовала категория на момент чека
            )
            .withColumn(
                'trnvr_lk_vat_rub_amt', # РТО всех товаров, попадающие в ЛК, не только по начислениям
                F.when(
                    F.col('is_cat_chosen') == 1, F.col('trnvr_vat_rub_amt')
                )
            )
        )
        # -- делаем агрегацию
        receipts_w_items_category_aggs_txn = (
            receipts_with_cats_result
            .groupBy(
                'user_id',
                'src_category_rk',
                'is_lib',
                'is_receipt_online',
                'is_qr_scan_type'
            )
            .agg(
                # Склеиваем уникальные бинарные чеки внутри базовой группы
                F.collect_set('receipt_rk').alias('txn_bin_set'),
                F.collect_set(F.when(F.col('is_active_category_at_txn') == 1, F.col('receipt_rk'))).alias('txn_bin_set_chosen'),
                # Суммы метрик
                F.sum('trnvr_vat_rub_amt').alias('rto'),
                F.sum('trnvr_promo_vat_rub_amt').alias('rto_promo'),
                F.sum('trnvr_points_vat_rub_amt').alias('rto_points'),
                F.sum('trnvr_lk_vat_rub_amt').alias('rto_lk'),
                F.sum('mrgn_amt').alias('mrgn'),
                F.sum('trnvr_base_uom_amt').alias('amt'),
                F.sum('loyalty_point_rub').alias('points_earn'),
                # Разделение по времени действия любимой категории (подумать над началом срабатывания и окончании отчетного периода)
                F.sum(F.when(F.col('is_active_category_at_txn') == 1, F.col('trnvr_vat_rub_amt'))).alias('rto_chosen'),
                F.sum(F.when(F.col('is_active_category_at_txn') == 1, F.col('trnvr_promo_vat_rub_amt'))).alias('rto_promo_chosen'),
                F.sum(F.when(F.col('is_active_category_at_txn') == 1, F.col('mrgn_amt'))).alias('mrgn_chosen'),
                F.sum(F.when(F.col('is_active_category_at_txn') == 1, F.col('trnvr_base_uom_amt'))).alias('amt_chosen')
            )
        )
        
        # -- инфо по записываемой таблице
        tbl_info_w = self.tools_lib.get_tbl_info('PIVOT_user_id_CATS_W_AGGS_TXN_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- запись
        self.tools_lib.tbl_write(
            spark_session = self.spark, 
            logger = self.logger,
            df = receipts_w_items_category_aggs_txn,
            tbl_info = tbl_info_w,
            is_force = is_reload
        )

        # читаем
        receipts_w_items_category_aggs_txn_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)

        # считаем количество фактически использованных ЛК
        lib_used_cats_by_user_id = (
            receipts_w_items_category_aggs_txn_cdh
            .filter(F.col('rto_lk') > 0)
            .groupBy('user_id')
            .agg(
                F.countDistinct(F.col('src_category_rk')).alias('used_cats_cnt')
            )
        )

        # добавляем кол-во фактического выбора
        lib_chosen_used_cats_by_user_id = (
            self.state.get('chosen_cats_w_user_id_uniq')
            .join(
                lib_used_cats_by_user_id,
                on = 'user_id',
                how = 'left'
            )
            .select(
                'user_id',
                'chosen_cats_cnt',
                'used_cats_cnt'
            )
        )
        
        # - количество товаров в категории и фактическое количество прошедших по категории
        # -- количество товаров в категории
        mat_fvrt_cat_cnt = (
            mat_fvrt_cat
            .groupBy(
                'src_category_rk'
            )
            .agg(
                F.countDistinct('item_rk').alias('plu_cnt') # 
            )
        )
        # -- считаем количество фактически пройденных товаров по категории
        lib_w_plu_user_id_cat_cdh_cnt = (
            receipts_with_cats_result
            .select(
                'user_id',
                'src_category_rk',
                'item_rk'
            )
            .distinct()
            .join( # наименование территории/дивизиона
                self.state.get('all_users_w_main_reg_cdh'),
                on = 'user_id',
                how = 'inner' # 
            )
            .groupBy(
                'terr_div_dk',
                'src_category_rk'
            )
            .agg(F.countDistinct('item_rk').alias('plu_cnt_actual'))
        )

        # -- соединяем тотал и факт
        mat_fvrt_cat_cnt_total = (
            mat_fvrt_cat_cnt
            .join(
                lib_w_plu_user_id_cat_cdh_cnt,
                on = 'src_category_rk',
                how = 'left'
            )
        )
        
        # возвращаем все датафреймы
        self.state.update({
            'receipts_w_items_category_aggs_txn_cdh': receipts_w_items_category_aggs_txn_cdh,
            'mat_fvrt_cat': mat_fvrt_cat,
            'mat_fvrt_cat_filtered': mat_fvrt_cat_filtered,
            'lib_w_plu_user_id_cat_cdh_cnt': lib_w_plu_user_id_cat_cdh_cnt,
            'lib_chosen_used_cats_by_user_id': lib_chosen_used_cats_by_user_id,
            'mat_fvrt_cat_cnt_total': mat_fvrt_cat_cnt_total,
            }
        )

    # ------------------------------------------------------------------------------------------
    # - 3. Подготовка к итоговой агрегации
    # ------------------------------------------------------------------------------------------
    # -- 3.1. receipts_w_items_category_aggs_txn_cnt_cdh
    # Чековые данные, rollup
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_pivot_user_id_cats_w_aggs_txn_cnt (self, iter_config, is_reload: bool = False):
        self.logger.info(f"Собираем таблицы receipts_w_items_category_aggs_txn_cnt_cdh")
        # -- забираем сформированную нами таблицу
        receipts_w_items_category_aggs_txn_cnt = (
            self.state.get('receipts_w_items_category_aggs_txn_cdh')
        )
        # -- инфо по записываемой таблице
        tbl_info_w = self.tools_lib.get_tbl_info('PIVOT_user_id_CATS_W_AGGS_TXN_CNT_SNDB', self.logger, 'CDH_SNDB', iter_config, self.params.TBL_METASTORE)
        # -- формируем итоговые срезы и пишем сразу в S3
        self.tools_lib.build_iterative_rollup(
            spark=self.spark,
            input_df=receipts_w_items_category_aggs_txn_cnt,
            group_cols=iter_config['ROLLUP_GRP_COLS_1'],
            agg_exprs=iter_config['ROLLUP_AGG_COLS_1'],
            target_tbl=tbl_info_w,
            is_reload = is_reload,
            logger = self.logger
        )
        # читаем 
        receipts_w_items_category_aggs_txn_cnt_cdh = self.tools_lib.tbl_read(self.spark, self.logger, tbl_info_w)
        
        # добавляем текстовые значения к флагам
        receipts_w_items_category_aggs_txn_cnt_nm_cdh = (
            receipts_w_items_category_aggs_txn_cnt_cdh
            .withColumnsRenamed( # для отчетов переименуем столбцы
                {
                    'rto':'total_rto',
                    'rto_points':'total_rto_points',
                    'rto_promo':'total_rto_promo',
                    'rto_lk':'total_rto_lk',
                    'mrgn':'total_mrgn',
                    'amt':'total_amt',
                    'points_earn':'total_points_earn',
                    'txn_cnt':'total_txn_cnt',
                    # по выбравшим ЛК
                    'txn_chosen_cnt':'total_txn_chosen_cnt',
                    'rto_chosen':'total_rto_chosen',
                    'rto_promo_chosen':'total_rto_promo_chosen',
                    'mrgn_chosen':'total_mrgn_chosen',
                    'amt_chosen':'total_amt_chosen',
                }
            )
        )

        # возвращаем все датафреймы
        self.state.update({
            'receipts_w_items_category_aggs_txn_cnt_cdh': receipts_w_items_category_aggs_txn_cnt_cdh,
            'receipts_w_items_category_aggs_txn_cnt_nm_cdh': receipts_w_items_category_aggs_txn_cnt_nm_cdh
            }
        )

    # ------------------------------------------------------------------------------------------
    # -- 3.3. pivot_user_id_w_aggs_exp
    # Агрегация для отчета по структуре
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_pivot_user_id_w_aggs_exp (self, iter_config):
        self.logger.info(f"Собираем таблицы pivot_user_id_w_aggs_exp")
        # - сводная таблица 
        pivot_user_id_w_aggs = (
            self.state.get('receipts_w_items_category_aggs_txn_cnt_nm_cdh')
            .filter(
                F.col('src_category_rk') == F.lit(str(iter_config['TOTAL_VALUES'][1])) # Итого
            )
        )
        # ....................................................................................................................
        # - создаем агрегирующую таблицу по пользователям из списка персонализации
        is_cat_chosen = F.col('is_cat_chosen') == 1
        is_partner = F.col('category_type') == 'partner'
        is_default = F.col('category_type') == 'default'
        is_alt_default = F.col('category_type') == 'alt_default'
        is_personal = F.col('category_type') == 'personal'
        is_secret = F.col('category_type') == 'secret'
        is_other = F.col('category_type') == 'other'

        # -- делаем сводную по пользователям, ранее падали только по выбранным категориям
        all_users_categories_pivot = (
            self.state.get('all_users_categories_final_cdh')
            .groupBy(
                'user_id',
                'pers_exp',
                'is_viewed_fc_page',
                'is_chd_chosen', 
                'is_cr_chosen', # 25082026 добавил
                'is_tc_app_used', # 02092026 добавил, флаг наличия сессии только в мобильном приложении Торговой сети
                'is_slk_user'
            )
            .agg(
                # считаем количество категорий разных типов для юзера
                F.count_if(is_partner).alias('partner'),
                F.count_if(is_default).alias('default'),
                F.count_if(is_alt_default).alias('alt_default'),
                F.count_if(is_personal).alias('personal'),
                F.count_if(is_secret).alias('secret'),
                F.count_if(is_other).alias('other'),
                # выбранные категории
                F.count_if(is_partner & is_cat_chosen).alias('partner_chosen'),
                F.count_if(is_default & is_cat_chosen).alias('default_chosen'),
                F.count_if(is_alt_default & is_cat_chosen).alias('alt_default_chosen'),
                F.count_if(is_personal & is_cat_chosen).alias('personal_chosen'),
                F.count_if(is_secret & is_cat_chosen).alias('secret_chosen'),
                F.count_if(is_other & is_cat_chosen).alias('other_chosen')
            )
            .join(# наименование территории/дивизиона
                self.state.get('all_users_w_main_reg_cdh'),
                on = 'user_id',
                how = 'left' # можем inner т.к. тут все кто есть в all_users
            )
            .join(# добавляем к пользователям количество выбранных и фактически использованных категорий
                self.state.get('lib_chosen_used_cats_by_user_id'),
                on = 'user_id',
                how = 'left'
            )
        )
        # -- проверяем, что у нас все заполнено и не потерялось
        all_users_categories_pivot.filter(F.col('terr_div_dk').isNull()).count()
        # ....................................................................................................................
        # - берем столбцы роллапов чтобы заполнить по ним пустоты на Итого значения
        col_names = iter_config['ROLLUP_GRP_COLS_1']
        # - объединяем
        pivot_user_id_w_aggs_exp = (
            all_users_categories_pivot
            .join(
                pivot_user_id_w_aggs,
                on = 'user_id',
                how = 'left'
            )
            .fillna( # т.к. соединение с фактом, то часть будет не заполнено, кидаем все на Итоговый срез
                iter_config['TOTAL_VALUES'][1], subset = col_names
            )
            .withColumns({ # добавялем флаги плательщиков
                'paying_total':F.col('total_rto').isNotNull()
            })
        )
        # возвращаем все датафреймы
        self.state.update({
            'pivot_user_id_w_aggs_exp': pivot_user_id_w_aggs_exp
            }
        )

    # ------------------------------------------------------------------------------------------
    # Сбор отчетности по структуре
    # ------------------------------------------------------------------------------------------ 
    @retry_step(attempts=3, delay=60)
    def load_structure_report(self, iter_config):
        self.logger.info("Формируем отчет по структуре")

        source_df = self.state.get('pivot_user_id_w_aggs_exp')
        period_date = iter_config['PERIOD_START_DATE']
        tc_code = iter_config['TC_CODE']

        groupby_cols = [
            'is_lib',
            'terr_div_nm',
            'pers_exp',
            'partner',
            'default',
            'alt_default',
            'personal',
            'secret',
            'other',
            'is_tc_app_used',
            'is_receipt_online',
            'is_qr_scan_type',
            'is_slk_user'
        ]

        # Reusable boolean conditions (matching original logic & try_cast semantics)
        is_chosen = F.col('is_chd_chosen').try_cast('int') == 1
        is_paying = F.col('paying_total').try_cast('int') == 1

        # Tag each row with all applicable report slices in a single pass
        version_tags = F.array_compact(F.array(
            F.lit('total'),
            F.when(F.col('№№') == 0, F.lit('total_wo_cr_chosen')),
            F.when((F.col('№№') == 1) & (F.col('№№') > 0), F.lit('viewed')),
            F.when(F.col('№№') == 1, F.lit('cr_chosen')),
        ))
        # В данном отчете мы смотрим выбранным по пользователям, есть ли выбор в целом у них или нет
        final_df_struct = (
            source_df
            .withColumn('version_name', F.explode(version_tags))
            .groupBy(*groupby_cols, 'version_name')
            .agg(
                # 
                F.count('user_id').alias('cnt_users'),
                F.count_if(is_chosen).alias('cnt_chosen'),
                F.count_if(F.col('total_points_earn') > 0).alias('cnt_points_earned'), # количество клиентов с начислениями
                F.sum('total_points_earn').alias('sum_total_points_earn'),
                F.sum('total_rto_points').alias('sum_total_rto_points_earn'),
                F.sum('total_rto_lk').alias('sum_total_rto_lk'),

                # 
                F.count_if(F.col('partner_chosen') > 0).alias('partner_chosen_cnt'),
                F.count_if(F.col('default_chosen') > 0).alias('default_chosen_cnt'),
                F.count_if(F.col('alt_default_chosen') > 0).alias('alt_default_chosen_cnt'),
                F.count_if(F.col('personal_chosen') > 0).alias('personal_chosen_cnt'),
                F.count_if(F.col('other_chosen') > 0).alias('other_chosen_cnt'),

                F.sum('partner_chosen').alias('partner_chosen_sum'),
                F.sum('default_chosen').alias('default_chosen_sum'),
                F.sum('alt_default_chosen').alias('alt_default_chosen_sum'),
                F.sum('personal_chosen').alias('personal_chosen_sum'),
                F.sum('other_chosen').alias('other_chosen_sum'),

                F.count_if(is_chosen & F.col('used_cats_cnt').isNotNull()).alias('cnt_chosen_used_cats'),

                # 
                # total_rto
                F.sum('total_rto').alias('sum_total_rto'),
                F.sum(F.when(is_chosen, F.col('total_rto'))).alias('sum_total_rto_chosen'),
                F.sum('total_rto_chosen').alias('sum_total_rto_category_chosen'),
                
                # total_rto_promo
                F.sum('total_rto_promo').alias('sum_total_rto_promo'),
                F.sum(F.when(is_chosen, F.col('total_rto_promo'))).alias('sum_total_rto_promo_chosen'),
                F.sum('total_rto_promo_chosen').alias('sum_total_rto_promo_category_chosen'),
                
                # total_mrgn
                F.sum('total_mrgn').alias('sum_total_mrgn'),
                F.sum(F.when(is_chosen, F.col('total_mrgn'))).alias('sum_total_mrgn_chosen'),
                F.sum('total_mrgn_chosen').alias('sum_total_mrgn_category_chosen'),
                
                # total_amt
                F.sum('total_amt').alias('sum_total_amt'),
                F.sum(F.when(is_chosen, F.col('total_amt'))).alias('sum_total_amt_chosen'),
                F.sum('total_amt_chosen').alias('sum_total_amt_category_chosen'),
                
                # total_txn_cnt
                F.sum('total_txn_cnt').alias('sum_total_txn_cnt'),
                F.sum(F.when(is_chosen, F.col('total_txn_cnt'))).alias('sum_total_txn_cnt_chosen'),
                F.sum('total_txn_chosen_cnt').alias('sum_total_txn_cnt_category_chosen'),
                
                # 
                F.count_if(is_paying).alias('cnt_paying_total'),
                F.count_if(is_chosen & is_paying).alias('cnt_chosen_paying_total'),
                
                F.avg(F.when(is_paying, F.col('chosen_cats_cnt'))).alias('cnt_avg_chosen_cats_total'),
                F.sum('chosen_cats_cnt').alias('cnt_sum_chosen_cats_total'),
                F.sum(F.when(is_paying, F.col('used_cats_cnt'))).alias('cnt_sum_used_cats_total'),
            )
            .withColumns({
                'report_date': F.to_date(F.lit(period_date)),
                'tc_code': F.lit(tc_code),
                'sum_total_rto_not_chosen': (F.coalesce(F.col('sum_total_rto'),F.lit(0)) - F.coalesce(F.col('sum_total_rto_chosen'),F.lit(0))),
                'sum_total_rto_promo_not_chosen': (F.coalesce(F.col('sum_total_rto_promo'), F.lit(0)) - F.coalesce(F.col('sum_total_rto_promo_chosen'), F.lit(0))),
                'sum_total_mrgn_not_chosen': (F.coalesce(F.col('sum_total_mrgn'), F.lit(0)) - F.coalesce(F.col('sum_total_mrgn_chosen'), F.lit(0))),
                'sum_total_amt_not_chosen': (F.coalesce(F.col('sum_total_amt'), F.lit(0)) - F.coalesce(F.col('sum_total_amt_chosen'), F.lit(0))),
                'sum_total_txn_cnt_not_chosen': (F.coalesce(F.col('sum_total_txn_cnt'), F.lit(0)) - F.coalesce(F.col('sum_total_txn_cnt_chosen'), F.lit(0))),
                'cnt_not_chosen_paying_total': (F.coalesce(F.col('cnt_paying_total'), F.lit(0)) - F.coalesce(F.col('cnt_chosen_paying_total'), F.lit(0))),
            })
        )

        self.state.update({'final_df_struct': final_df_struct})

    # ------------------------------------------------------------------------------------------
    # -- 3.4. pivot_user_id_cats_w_aggs_exp
    # Агрегация для отчета по категориям
    # ------------------------------------------------------------------------------------------
    @retry_step(attempts=3, delay=60)
    def load_pivot_user_id_cats_w_aggs_exp (self, iter_config):
        self.logger.info(f"Собираем таблицы pivot_user_id_cats_w_aggs_exp")
        # заполненная таблица по флагам (0/1) и итоговым значениям (-1)
        pivot_user_id_w_aggs = (
            self.state.get('receipts_w_items_category_aggs_txn_cnt_nm_cdh')
            .filter(
                F.col('is_lib') == iter_config['TOTAL_VALUES'][1] # Итого
            )
       )
        # - берем столбцы роллапов чтобы заполнить по ним пустоты на Итого значения
        col_names = iter_config['ROLLUP_GRP_COLS_1']
        # дополняем доп.данными для отчета по категориям
        pivot_user_id_cats_w_aggs_exp = (
            self.state.get('all_users_categories_final_cdh').alias('uc')
            .join(# 
                self.state.get('all_users_w_main_reg_cdh').alias('reg'),
                on = 'user_id',
                how = 'inner' # можем inner т.к. тут все кто есть в all_users
            )
            .join( # чековые данные
                pivot_user_id_w_aggs.alias('p'),
                on = ['user_id','src_category_rk'],
                how = 'left'
            )
            .join( # 
                self.state.get('mat_group_key_clean_names').alias('mc'),
                on = 'src_category_rk',
                how = 'left'
            )
            .join( # 
                self.state.get('mat_fvrt_cat_cnt_total').alias('cat_cnt'),
                on = ['terr_div_dk','src_category_rk'],
                how = 'left'
            )
            .fillna( # 
                iter_config['TOTAL_VALUES'][1], subset = col_names
            )
            .withColumns({ # 
                'paying_total': F.col('total_rto').isNotNull(),
                'paying_chosen_total': F.col('total_rto_chosen').isNotNull(),
            })
            .select(
                'user_id',
                'pers_exp',
                'is_viewed_fc_page',
                'is_cr_chosen', # 25082026 добавил
                'is_tc_app_used', # 02092026 добавил, флаг наличия сессии только в мобильном приложении Торговой сети
                'is_slk_user',
                'group_name',
                'is_cat_chosen',
                'is_cat_promo', # 23042026 добавил
                'is_cat_partner', # 23042026 добавил
                F.col('uc.is_secret_lk').alias('is_secret_lk'), # 03112026 добавил
                'is_receipt_online', # 18092026 добавил
                'is_qr_scan_type', # 18092026 добавил
                'category_type', # 04052026 добавил
                'cb_virtual', # 04052026 добавил
                'terr_div_nm',
                'total_rto',
                'total_rto_lk',
                'total_rto_points',
                'total_rto_promo',
                'total_mrgn',
                'total_amt',
                'total_points_earn',
                'total_txn_cnt',
                # суммы по выбравшим
                'total_txn_chosen_cnt',
                'total_rto_chosen',
                'total_rto_promo_chosen',
                'total_mrgn_chosen',
                'total_amt_chosen',
                #
                'plu_cnt', # 23042026 добавил
                'plu_cnt_actual', # 23042026 добавил
                'paying_total',
                'paying_chosen_total'
            )
        )
        
        # возвращаем все датафреймы
        self.state.update({
            'pivot_user_id_cats_w_aggs_exp': pivot_user_id_cats_w_aggs_exp
            }
        )

    # ------------------------------------------------------------------------------------------
    # Сбор отчетности по категориям
    # ------------------------------------------------------------------------------------------ 
    @retry_step(attempts=3, delay=60)
    def load_categories_report(self, iter_config):
        self.logger.info("Формируем отчет по категориям")

        source_df = self.state.get('pivot_user_id_cats_w_aggs_exp')
        period_date = iter_config['PERIOD_START_DATE']
        tc_code = iter_config['TC_CODE']

        groupby_cols = [
            'terr_div_nm',
            'group_name',
            'category_type',
            'plu_cnt',
            'plu_cnt_actual',
            'is_cat_promo',
            'is_cat_partner',
            'is_secret_lk',
            'pers_exp',
            'is_tc_app_used',
            'is_receipt_online',
            'is_qr_scan_type',
            'is_slk_user',
        ]

        # 
        is_chosen = F.col('is_cat_chosen').try_cast('int') == 1
        is_paying = F.col('paying_total').try_cast('int') == 1

        # 
        version_tags = F.array_compact(F.array(
            F.lit('total'),
            F.when(F.col('is_cr_chosen') == 0, F.lit('total_wo_cr_chosen')),
            F.when((F.col('is_viewed_fc_page') == 1) & (F.col('total_rto') > 0), F.lit('viewed')),
            F.when(F.col('is_cr_chosen') == 1, F.lit('cr_chosen')),
        ))

        final_df_cats = (
            source_df
            .withColumn('version_name', F.explode(version_tags))
            .groupBy(*groupby_cols, 'version_name')
            .agg(
                # 
                F.count('user_id').alias('cnt_users'),
                F.count_if(is_chosen).alias('cnt_chosen'),
                F.count_if(F.col('total_points_earn') > 0).alias('cnt_points_earned'), # количество клиентов с начислениями
                F.sum('total_points_earn').alias('sum_total_points_earn'),
                F.sum('total_rto_points').alias('sum_total_rto_points_earn'),
                F.sum('total_rto_lk').alias('sum_total_rto_lk'),

                # 
                F.sum('cb_virtual').alias('cb_virtual_offer'),
                F.sum(F.when(is_chosen, F.col('cb_virtual'))).alias('cb_virtual_chosen'),

                # 
                # total_rto
                F.sum('total_rto').alias('sum_total_rto'),
                F.sum('total_rto_chosen').alias('sum_total_rto_chosen'),
                
                # total_rto_promo
                F.sum('total_rto_promo').alias('sum_total_rto_promo'),
                F.sum('total_rto_promo_chosen').alias('sum_total_rto_promo_chosen'),
                
                # total_mrgn
                F.sum('total_mrgn').alias('sum_total_mrgn'),
                F.sum('total_mrgn_chosen').alias('sum_total_mrgn_chosen'),
                
                # total_amt
                F.sum('total_amt').alias('sum_total_amt'),
                F.sum('total_amt_chosen').alias('sum_total_amt_chosen'),
                
                # total_txn_cnt
                F.sum('total_txn_cnt').alias('sum_total_txn_cnt'),
                F.sum('total_txn_chosen_cnt').alias('sum_total_txn_cnt_chosen'),

                # 
                F.count_if(is_paying).alias('cnt_paying_total'),
                F.count_if(is_chosen & is_paying).alias('cnt_chosen_paying_total'),
            )
            .withColumns({
                'report_date': F.to_date(F.lit(period_date)),
                'tc_code': F.lit(tc_code),
                'sum_total_rto_not_chosen': (F.coalesce(F.col('sum_total_rto'),F.lit(0)) - F.coalesce(F.col('sum_total_rto_chosen'),F.lit(0))),
                'sum_total_rto_promo_not_chosen': (F.coalesce(F.col('sum_total_rto_promo'), F.lit(0)) - F.coalesce(F.col('sum_total_rto_promo_chosen'), F.lit(0))),
                'sum_total_mrgn_not_chosen': (F.coalesce(F.col('sum_total_mrgn'), F.lit(0)) - F.coalesce(F.col('sum_total_mrgn_chosen'), F.lit(0))),
                'sum_total_amt_not_chosen': (F.coalesce(F.col('sum_total_amt'), F.lit(0)) - F.coalesce(F.col('sum_total_amt_chosen'), F.lit(0))),
                'sum_total_txn_cnt_not_chosen': (F.coalesce(F.col('sum_total_txn_cnt'), F.lit(0)) - F.coalesce(F.col('sum_total_txn_cnt_chosen'), F.lit(0))),
                'cnt_not_chosen_paying_total': (F.coalesce(F.col('cnt_paying_total'), F.lit(0)) - F.coalesce(F.col('cnt_chosen_paying_total'), F.lit(0))),
            })
        )

        self.state.update({'final_df_cats': final_df_cats})