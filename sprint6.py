from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
import pandas as pd
import gspread
import pendulum

GOOGLE_SHEET_ID = '1IZGMJ06PRS9jpZlyx-A9axC9W8vu-j3FDDxryeY09F4'
CREDENTIALS_PATH = '/opt/airflow/dags/credentials.json'

default_args = {
    'owner': 'intern',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2026, 1, 1, tz="Asia/Almaty"),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_google_sheets_export():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()

    gc = gspread.service_account(filename=CREDENTIALS_PATH)
    sh = gc.open_by_key(GOOGLE_SHEET_ID)

    marts = {
        'quality_of_knowledge': "select * from mart.mart_quality_of_knowledge;",
        'attendance': "select * from mart.mart_attendance;"
    }

    for sheet_name, query in marts.items():
        df = pd.read_sql_query(query, conn)

        for col in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[col]) or df[col].dtype == 'object':
                df[col] = df[col].astype(str)

        data_to_write = [df.columns.values.tolist()] + df.values.tolist()

        try:
            worksheet = sh.worksheet(sheet_name)
        except gspread.exceptions.WorksheetNotFound:
            worksheet = sh.add_worksheet(title=sheet_name, rows="100", cols="20")

        worksheet.clear()
        worksheet.update('A1', data_to_write)
        print(f"Данные успешно обновлены на листе: {sheet_name}")

    conn.close()

with DAG(
    'sprint6_edtech_etl_pipeline',
    default_args=default_args,
    description='Финальный ETL пайплайн: DQ логирование -> DWH -> Расчет витрин -> Экспорт в Sheets',
    schedule_interval='0 7 * * *',
    catchup=False,
    max_active_runs=1
) as dag:

    conn_id = 'postgres_default'

    # 1 Логирование начала пайплайна
    start_load = SQLExecuteQueryOperator(
        task_id='start_load',
        conn_id=conn_id,
        sql="insert into raw.etl_dag_runs(dag_id, run_id, status, started_at) values ('{{dag.dag_id}}','{{run_id}}', 'RUNNING',NOW());"
    )

    # 2 Проверка качества данных
    run_dq_checks = SQLExecuteQueryOperator(
        task_id='run_dq_checks',
        conn_id=conn_id,
        sql="""
            truncate table raw.dq_log;

            insert into raw.dq_log (table_name, issue_code, actual_count)
            select 'students', 'Повторяющийся ИИН ученика', sum(cnt)
            from (select count(*) as cnt from raw.students group by iin having count(*) > 1) sub;

            insert into raw.dq_log (table_name, issue_code, actual_count)
            select 'students', 'У ученика отсутствует school_id', count(*) from raw.students where school_id is null;

            insert into raw.dq_log (table_name, issue_code, actual_count)
            select 'student_marks', 'Оценка выше максимального балла', count(*) from raw.student_marks where mark > mark_max;

            insert into raw.dq_log (table_name, issue_code, actual_count)
            select 'student_marks', 'В оценке отсутствует subject_id', count(*) from raw.student_marks where subject_id is null;

            insert into raw.dq_log (table_name, issue_code, actual_count)
            select 'student_marks', 'Удалённые оценки', count(*) from raw.student_marks where deleted_at is not null;

            insert into raw.dq_log (table_name, issue_code, actual_count)
            select 'student_attendance', 'Некорректный статус посещаемости', count(*) from raw.student_attendance where upper(status) not in ('PRESENT', 'ABSENT', 'LATE', 'EXCUSED');
        """
    )

    # 3 Полная перезаливка и очистка слоев DIM в DWH
    build_dwh_dimensions = SQLExecuteQueryOperator(
        task_id='build_dwh_dimensions',
        conn_id=conn_id,
        sql="""
            truncate table dwh.dim_student cascade;
            truncate table dwh.dim_group cascade;
            truncate table dwh.dim_school cascade;
            truncate table dwh.dim_subject cascade;
            truncate table dwh.dim_department cascade;
            truncate table dwh.dim_region cascade;

            -- Регионы
            insert into dwh.dim_region (region_id, region_name, region_code)
            select distinct region_id, region_name, region_code from raw.regions where region_id is not null;

            -- Департаменты
            insert into dwh.dim_department (department_id, region_id, department_name)
            select distinct department_id, region_id, department_name from raw.departments where department_id is not null;

            -- Школы (Дедупликация по БИН + нормализация типов + ТЕХНИЧЕСКАЯ ЗАГЛУШКА -1)
            with grouped_schools as (
                select
                    min(s.school_id) as school_id,
                    s.bin,
                    max(s.school_name) as school_name,
                    max(s.department_id) as department_id,
                    max(s.locality_type) as locality_type,
                    max(s.education_lang) as education_lang, 
                    case
                        when max(s.school_name) like '%мектеп-гимназия%' then 'gymnasium'
                        when max(s.school_name) like '%гимназия%' then 'gymnasium'
                        when max(s.school_name) like '%мектеп-лицей%' then 'lyceum'
                        when max(s.school_name) like '%лицей%' then 'lyceum'
                        when max(s.school_name) like '%орта мектеп%' then 'regular'
                        when max(s.school_name) like '%жалпы білім беретін мектеп%' then 'regular'
                        else max(s.school_type)
                    end as school_type,
                    bool_or(s.is_active) as is_active
                from raw.schools s
                where s.school_id is not null and s.bin is not null
                group by s.bin
            )
            insert into dwh.dim_school (school_id, school_name, bin, locality_type, school_type, education_lang, is_active, department_id, department_name, region_id, region_name)
            select gs.school_id, gs.school_name, gs.bin, gs.locality_type, gs.school_type, gs.education_lang, gs.is_active, d.department_id, d.department_name, d.region_id, r.region_name
            from grouped_schools gs

            left join raw.departments d on d.department_id = gs.department_id
            left join raw.regions r on d.region_id = r.region_id
            union all
            select -1, 'Неизвестная школа', '000000000000', 'unknown', 'unknown', 'unknown', false, -1, 'Неизвестный департамент', -1, 'Неизвестный регион';

            -- Группы/Классы
            insert into dwh.dim_group (group_id, school_id, grade, letter, edu_year, shift, is_active)
            select distinct g.group_id, COALESCE(map.school_id, g.school_id) as school_id, g.grade, g.letter, g.edu_year, g.shift, g.is_active
            from raw.groups g
            left join raw.schools s ON s.school_id = g.school_id
            left join dwh.dim_school map on map.school_name = s.school_name and map.department_id = s.department_id and map.education_lang = s.education_lang
            where g.group_id is not null;

            -- Предметы
            insert into dwh.dim_subject (subject_id, subject_name, subject_group)
            select distinct subject_id, subject_name, subject_group from raw.subjects where subject_id is not null;

            -- Студенты (Склонение фамилий + Привязка к заглушке -1 + Строгая валидация ИИН)
            with analyzed_students as (
                select st.student_id, st.iin, st.full_name, st.gender, st.birth_date, st.group_id, st.school_id, st.enrolled_at, st.is_active, split_part(st.full_name, ' ', 1) as current_lastname
                from raw.students st
            )
            insert into dwh.dim_student (student_id, iin, full_name, gender, birth_date, group_id, school_id, enrolled_at, is_active, is_valid_iin)
            select distinct
                as_st.student_id, as_st.iin,
                case 
                    when upper(as_st.gender) = 'F' and upper(as_st.current_lastname) not in('КИМ', 'ЛИ') and lower(as_st.current_lastname) not like '%а' and position(' ' IN as_st.full_name) > 0
                    then concat(as_st.current_lastname, 'а', substring(as_st.full_name from position(' ' IN as_st.full_name)))
                    else as_st.full_name
                end as full_name,
                as_st.gender, as_st.birth_date, as_st.group_id,
                coalesce(map.school_id, as_st.school_id, -1) as school_id, -- Маппинг или заглушка
                as_st.enrolled_at, as_st.is_active,
                case when as_st.iin ~ '^\d{12}$' and substring(as_st.iin from 1 for 6) = to_char(as_st.birth_date, 'yymmdd') then true else false end
            from analyzed_students as_st
            left join raw.schools s on s.school_id = as_st.school_id
            left join dwh.dim_school map on map.school_name = s.school_name and map.department_id = s.department_id and map.education_lang = s.education_lang
            where as_st.student_id is not null;
        """
    )

    # 4 Перезаливка и фильтрация слоев FACT в DWH
    build_dwh_facts = SQLExecuteQueryOperator(
        task_id='build_dwh_facts',
        conn_id=conn_id,
        sql="""
            truncate table dwh.fact_marks cascade;
            truncate table dwh.fact_attendance cascade;

            insert into dwh.fact_marks (mark_id, student_id, period_id, school_id, group_id, subject_id, mark_type, mark, mark_max, mark_date)
            select rm.mark_id, rm.student_id, rm.period_id, rm.school_id, rm.group_id, rm.subject_id, rm.mark_type, rm.mark, rm.mark_max, rm.mark_date
            from raw.student_marks rm
            where rm.deleted_at is null and rm.mark <= rm.mark_max and rm.subject_id is not null and rm.mark is not null;

            insert into dwh.fact_attendance (attendance_id, student_id, school_id, group_id, subject_id, attendance_date, status, minutes_late)
            select ra.attendance_id, ra.student_id, ra.school_id, ra.group_id, ra.subject_id, ra.attendance_date, 
                -- меняем время опоздания лэйт=0 на презент 
                case
                    when upper(ra.status) = 'LATE' and coalesce(ra.minutes_late, 0) = 0 then 'PRESENT'
                    else ra.status
                end as status, 
                ra.minutes_late
            from raw.student_attendance ra
            where upper(ra.status) in ('PRESENT', 'ABSENT', 'LATE', 'EXCUSED') and ra.status is not null;
        """
    )

    # 5 Расчет витрин с учетом LEFT JOIN для безопасного вывода школы-заглушки
    build_marts = SQLExecuteQueryOperator(
        task_id='build_marts',
        conn_id=conn_id,
        sql="""
            -- Добавляем колонку updated_at, если её ещё нет (безопасно при повторных запусках)
            alter table mart.mart_attendance add column if not exists updated_at timestamp;
            alter table mart.mart_quality_of_knowledge add column if not exists updated_at timestamp;

            -- Витрина посещаемости
            truncate table mart.mart_attendance;
            insert into mart.mart_attendance (attendance_date, region_id, region_name, department_id, department_name, school_id, school_name, group_id, class_name, subject_id, subject_name, total_lessons, count_presents, count_absences, total_minutes_late, updated_at)
            select fa.attendance_date, sch.region_id, sch.region_name, sch.department_id, sch.department_name, fa.school_id, sch.school_name, fa.group_id, concat(grp.grade, grp.letter), fa.subject_id, sub.subject_name,
                count(fa.attendance_id), count(case when upper(fa.status) = 'PRESENT' then 1 end), count(case when upper(fa.status) = 'ABSENT' then 1 end), coalesce(SUM(fa.minutes_late), 0), now()
            from dwh.fact_attendance fa
            left join dwh.dim_school sch on fa.school_id = sch.school_id
            left join dwh.dim_group grp on fa.group_id = grp.group_id
            left join dwh.dim_subject sub on fa.subject_id = sub.subject_id
            group by fa.attendance_date, sch.region_id, sch.region_name, sch.department_id, sch.department_name, fa.school_id, sch.school_name, fa.group_id, grp.grade, grp.letter, fa.subject_id, sub.subject_name;

            -- Витрина успеваемости (СОР/СОЧ)
            truncate table mart.mart_quality_of_knowledge;
            insert into mart.mart_quality_of_knowledge (period_id, region_id, region_name, department_id, department_name, school_id, school_name, group_id, class_name, subject_id, subject_name, total_marks, count_fives, count_fours, count_threes, count_twos, avg_mark, quality_of_knowledge_pct, academic_performance_pct, updated_at)
            with calculated_marks as (
                select fm.*,
                    case
                        when fm.mark_max <= 0 then 2
                        when (fm.mark::numeric / fm.mark_max) * 100 >= 85 then 5
                        when (fm.mark::numeric / fm.mark_max) * 100 >= 65 then 4
                        when (fm.mark::numeric / fm.mark_max) * 100 >= 40 then 3
                        else 2
                    end as traditional_mark
                from dwh.fact_marks fm
            ),
            aggregated_marks as (
                select cm.period_id, sch.region_id, sch.region_name, sch.department_id, sch.department_name, cm.school_id, sch.school_name, cm.group_id, CONCAT(grp.grade, grp.letter) as class_name, cm.subject_id, sub.subject_name,
                    count(*) as total_marks, count(case when cm.traditional_mark = 5 then 1 end) as count_fives, count(case when cm.traditional_mark = 4 then 1 end) as count_fours, count(case when cm.traditional_mark = 3 then 1 end) as count_threes, count(case when cm.traditional_mark = 2 then 1 end) as count_twos, avg(cm.traditional_mark) as avg_mark
                from calculated_marks cm
                left join dwh.dim_school sch on cm.school_id = sch.school_id
                left join dwh.dim_group grp on cm.group_id = grp.group_id
                left join dwh.dim_subject sub on cm.subject_id = sub.subject_id
                group by cm.period_id, sch.region_id, sch.region_name, sch.department_id, sch.department_name, cm.school_id, sch.school_name, cm.group_id, grp.grade, grp.letter, cm.subject_id, sub.subject_name
            )
            select period_id, region_id, region_name, department_id, department_name, school_id, school_name, group_id, class_name, subject_id, subject_name, total_marks, count_fives, count_fours, count_threes, count_twos, ROUND(avg_mark, 2),
                round(case when total_marks > 0 then ((count_fives + count_fours)::numeric / total_marks) * 100 else 0 end, 2),
                round(case when total_marks > 0 then ((count_fives + count_fours + count_threes)::numeric / total_marks) * 100 else 0 end, 2),
                now()
            from aggregated_marks;
        """)

    # Таск выгрузки
    export_marts_to_sheets = PythonOperator(
        task_id='export_marts_to_sheets',
        python_callable=run_google_sheets_export
    )

    # 6 Логирование успешного завершения пайплайна (срабатывает, если выгрузка успешна)
    finish_load_success = SQLExecuteQueryOperator(
        task_id='finish_load_success',
        conn_id=conn_id,
        sql="""
            update raw.etl_dag_runs 
            set status = 'SUCCESS', finished_at = now()
            where dag_id = '{{ dag.dag_id }}' and run_id = '{{ run_id }}' and status = 'RUNNING';
        """,
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    # 7 Логирование падения пайплайна (срабатывает, если упадет витрина ИЛИ выгрузка)
    finish_load_failed = SQLExecuteQueryOperator(
        task_id='finish_load_failed',
        conn_id=conn_id,
        sql="""
            update raw.etl_dag_runs 
            set status = 'FAILED', finished_at = now(), error_message = 'One of the ETL steps failed.'
            where dag_id = '{{ dag.dag_id }}' and run_id = '{{ run_id }}' and status = 'RUNNING';
        """,
        trigger_rule=TriggerRule.ONE_FAILED
    )

    # Настройка цепочки зависимостей:
    start_load >> run_dq_checks >> build_dwh_dimensions >> build_dwh_facts >> build_marts

    # Витрина идет в выгрузку, а после успешной выгрузки — завершаем лог
    build_marts >> export_marts_to_sheets >> finish_load_success

    # Если упадет расчет витрин ИЛИ сама выгрузка, сработает лог ошибки
    build_marts >> finish_load_failed
    export_marts_to_sheets >> finish_load_failed