-- очистка таблиц для двх
-- Включаем каскадное удаление, чтобы не ругались внешние ключи
truncate table dwh.dim_student cascade;
truncate table dwh.dim_group cascade;
truncate table dwh.dim_school cascade;
truncate table dwh.dim_subject cascade;
truncate table dwh.dim_department cascade;
truncate table dwh.dim_region;

-- 1 Справочник регионов
insert into dwh.dim_region (region_id, region_name, region_code)
select distinct region_id, region_name, region_code
from raw.regions
where region_id is not null;

-- 2 Справочник департаментов
insert into dwh.dim_department (department_id, region_id, department_name)
select distinct department_id, region_id, department_name
from raw.departments
where department_id is not null;

-- 3 Справочник школ
-- создаем временную виртуальную таблицу
with grouped_schools as(
    select min(s.school_id) as school_id,
           s.bin,
           max(s.school_name) as school_name,
           max(s.department_id) as department_id,
           max(s.locality_type) as locality_type,
           max(s.education_lang) as education_lang,

           case when max(s.school_name) like '%мектеп-гимназия%' then 'gymnasium'
                when max(s.school_name) like 'гимназия' then 'gymnasium'
                when max(s.school_name) like 'мектеп-лицей' then 'lyceum'
                when max(s.school_name) like 'лицей' then 'lyceum'
                when max(s.school_name) like 'орта мектеп' then 'regular'
                when max(s.school_name) like 'жалпы білім беретін мектеп' then 'regular'
                else max(s.school_type)
           end as school_type,
            bool_or(s.is_active) as is_active
        from raw.schools s 
        where s.school_id is not null and s.bin is not null
        group by s.bin
)
insert into dwh.dim_school(
                           school_id, school_name,bin,locality_type,school_type,
                           education_lang, is_active, department_id, department_name,
                           region_id, region_name
)
select gs.school_id, gs.school_name, gs.bin, gs.locality_type, gs.school_type,
           gs.education_lang,gs.is_active,d.department_id, d.department_name,
           d.region_id, r.region_name
from grouped_schools gs

left join raw.departments d on d.department_id = gs.department_id
left join raw.regions r on r.region_id=d.region_id

union all

-- заглушка данных без школы
select -1, 'Неизвестная школа', '000000000000', 'unkown',
       'unkown', false, -1, 'Неизвестный департамент',
       -1, 'Неизвестный регион';

-- 4 справлчник групп/ классов с привязкой к айди школ
insert into dwh.dim_group (group_id, school_id, grade, letter, edu_year, shift, is_active)
select distinct
    g.group_id,
    coalesce(map.school_id, g.school_id)  as school_id,
    g.grade,
    g.letter,
    g.edu_year,
    g.shift,
    g.is_active
from raw.groups g
left join raw.schools s on s.school_id=g.school_id
left join dwh.dim_school map on map.school_name =s.school_name
and map.department_id= s.department_id
and map.education_lang=s.education_lang
where g.group_id is not null;


-- 5 Справочник предметов (dim_subject)
insert into dwh.dim_subject (subject_id, subject_name, subject_group)
select distinct subject_id, subject_name, subject_group
    from raw.subjects
        where subject_id is not null;

-- 6 создает виртуальную таблицу для справочника студентов
with analyzed_students as (
    select st.student_id,
           st.iin,
           st.full_name,
           st.gender,
           st.birth_date,
           st.group_id,
           st.school_id,
           st.enrolled_at,
           st.is_active,
           split_part(st.full_name, ' ', 1) as current_lastname
    from raw.students st
)
insert into dwh.dim_student(
                            student_id,iin,full_name, gender,birth_date,
                            group_id, school_id, enrolled_at, is_active, is_valid_iin
)
select distinct as_st.student_id,
                as_st.iin,
            case when upper(as_st.gender)='F'
                and upper(as_st.current_lastname) not in ('КИМ', 'ЛИ')
                and lower(as_st.current_lastname) not like '%a'
                and position (' ' in as_st.full_name) >0
            then concat (as_st.current_lastname, 'a',
     substring(as_st.full_name from position (' ' in as_st.full_name))
     ) else as_st.full_name
end as full_name,
    as_st.gender,
    as_st.birth_date,
    as_st.group_id,
    -- если маппинг не сработал и изначально был нул то ставим -1
    coalesce (map.school_id, as_st.school_id, -1) as school_id,
    as_st.enrolled_at,
    as_st.is_active,
    case when as_st.iin ~ '^\d{12}$'
    and substring(as_st.iin from 1 for 6) = to_char(as_st.birth_date, 'yymmdd')
    then true
    else false
    end as is_valid_iin
from analyzed_students as_st
left join raw.schools s on s.school_id= as_st.school_id
left join dwh.dim_school map on s.school_name = s.school_name
and map.department_id=s.department_id
and map.education_lang= s.education_lang
where as_st.student_id is not null;

-- построение витрин

-- очищаем старые расчеты
truncate table mart.mart_attendance;
truncate table mart.mart_quality_of_knowledge;

-- 1 март по посещаемости
insert into mart.mart_attendance(
                        attendance_date, region_id, region_name, department_id, department_name,
    school_id, school_name, group_id, class_name, subject_id, subject_name,
    total_lessons, count_presents, count_absences, total_minutes_late
)
select
    fa.attendance_date,
    sch.region_id,
    sch.region_name,
    sch.department_id,
    sch.department_name,
    fa.school_id,
    sch.school_name,
    fa.group_id,
    concat(grp.grade, grp.letter) as class_name,
    fa.subject_id,
    sub.subject_name,
    count(fa.attendance_id) as total_lessons,
    count(case when upper(fa.status) = 'present' then 1 end) as count_presents,
    count(case when upper(fa.status) = 'absent' then 1 end) as count_absences,
    coalesce(sum(fa.minutes_late), 0) as total_minutes_late
from dwh.fact_attendance fa
left join dwh.dim_school sch on fa.school_id = sch.school_id
left join dwh.dim_group grp on fa.group_id = grp.group_id
left join dwh.dim_subject sub on fa.subject_id = sub.subject_id
group by
    fa.attendance_date,
    sch.region_id,
    sch.region_name,
    sch.department_id,
    sch.department_name,
    fa.school_id,
    sch.school_name,
    fa.group_id,
    grp.grade,
    grp.letter,
    fa.subject_id,
    sub.subject_name;

-- 2 март: успеваемость и качество знаний
insert into mart.mart_quality_of_knowledge(
    period_id, region_id, region_name, department_id, department_name,
    school_id, school_name, group_id, class_name, subject_id, subject_name,
    total_marks, count_fives, count_fours, count_threes, count_twos,
    avg_mark, quality_of_knowledge_pct, academic_performance_pct
)

with calculated_marks as(
    select fm.*,
        case when fm.mark_max<=0 then 2
            when (fm.mark:: numeric/ fm.mark_max) *100 >=85 then 5
            when (fm.mark::numeric/fm.mark_max)*100>=65 then 4
            when (fm.mark::numeric/fm.mark_max)*100>=40 then 3
            else 2
        end as traditional_mark
    from dwh.fact_marks fm
),
    aggregated_marks as (
        select cm.period_id,
        sch.region_id,
        sch.region_name,
        sch.department_id,
        sch.department_name,
        cm.school_id,
        sch.school_name,
        cm.group_id,
        concat(grp.grade, grp.letter) as class_name,
        cm.subject_id,
        sub.subject_name,
        count(*) as total_marks,
        count(case when cm.traditional_mark= 5 then 1 end) as count_fives,
        count(case when cm.traditional_mark= 4 then 1 end) as count_fours,
        count(case when cm.traditional_mark= 3 then 1 end) as count_threes,
        count(case when cm.traditional_mark= 2 then 1 end) as count_twos,
        avg(cm.traditional_mark) as avg_mark
        from calculated_marks cm
        left join dwh.dim_school sch on cm.school_id= sch.school_id
        left join dwh.dim_group grp on cm.school_id =grp.group_id
        left join dwh.dim_subject sub on cm.school_id=sub.subject_id

        group by
            cm.period_id,
        sch.region_id,
        sch.region_name,
        sch.department_id,
        sch.department_name,
        cm.school_id,
        sch.school_name,
        cm.group_id,
        grp.grade,
        grp.letter,
        cm.subject_id,
        sub.subject_name
    )
-- считаем финальные проценты качества знаний и успеваемости
select period_id, region_id, region_name, department_id, department_name,
    school_id, school_name, group_id, class_name, subject_id, subject_name,
    total_marks, count_fives, count_fours, count_threes, count_twos,
    round (avg_mark, 2) as avg_mark,
    round( case when total_marks>0 then ((count_fives+ count_fours):: numeric/ total_marks)*100 else 0 end, 2) as quality_knowledge_pct,
    round (case when total_marks >0 then ((count_fives+count_fours+count_threes)::numeric / total_marks)*100 else 0 end,2) as academic_performance_pct

from aggregated_marks;