-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{ config(materialized='table') }}

-- GPAs get their own newest API year, separate from int_ef3__student_academic_records.
-- A newer ODS often resends the academic record without its GPA, so following the record would lose the GPA.
-- This model keeps the GPAs from the newest API year that sent a non-null GPA for each student and school year.
with stg_academic_records as (
    select * from {{ ref('stg_ef3__student_academic_records') }}
),

stg_gpas as (
    select * from {{ ref('stg_ef3__student_academic_records__gpas') }}
),

-- GPAs sent in the grade point averages list.
list_gpas as (
    select
        stg_academic_records.tenant_code,
        stg_academic_records.api_year,
        stg_academic_records.k_student_academic_record,
        stg_academic_records.k_student,
        stg_academic_records.k_student_xyear,
        stg_academic_records.k_lea,
        stg_academic_records.k_school,
        stg_academic_records.school_year,
        stg_academic_records.academic_term,
        stg_gpas.gpa_type,
        stg_gpas.gpa_value,
        stg_gpas.is_cumulative,
        stg_gpas.max_gpa_value
    from stg_gpas
    join stg_academic_records
        on stg_gpas.k_student_academic_record = stg_academic_records.k_student_academic_record
        and stg_gpas.api_year = stg_academic_records.api_year
),

-- GPAs sent in the deprecated cumulative and session fields, used before Data Standard 5.
legacy_gpas as (
    select
        tenant_code,
        api_year,
        k_student_academic_record,
        k_student,
        k_student_xyear,
        k_lea,
        k_school,
        school_year,
        academic_term,
        'Cumulative, unknown weighting' as gpa_type,
        cumulative_gpa as gpa_value,
        true as is_cumulative,
        null as max_gpa_value
    from stg_academic_records
    union all
    select
        tenant_code,
        api_year,
        k_student_academic_record,
        k_student,
        k_student_xyear,
        k_lea,
        k_school,
        school_year,
        academic_term,
        'Non-cumulative, unknown weighting' as gpa_type,
        session_gpa as gpa_value,
        false as is_cumulative,
        null as max_gpa_value
    from stg_academic_records
),

-- The null filter must run before the newest API year window.
-- If the window ran first, a newer ODS that sent the record without a GPA would win, and the GPA would be lost.
non_null_gpas as (
    select * from list_gpas
    where gpa_value is not null
    union all
    select * from legacy_gpas
    where gpa_value is not null
)

select * from non_null_gpas
qualify api_year = max(api_year) over (
    partition by tenant_code, k_student_xyear, school_year
)
