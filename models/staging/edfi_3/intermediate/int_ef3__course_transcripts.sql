-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{ config(materialized='table') }}

-- Course transcripts are kept only for academic records that int_ef3__student_academic_records kept.
-- For each of those records, this model keeps the transcripts from the newest API year that sent transcripts for it.
-- Usually that is the same API year as the record. When a newer ODS resent the record without its transcripts,
-- the transcripts from the older ODS are kept instead of dropping them, the same way GPAs fall back.
-- A newer ODS that did send transcripts for the record is treated as complete, so its removals and recodes win.
with stg_course_transcripts as (
    select * from {{ ref('stg_ef3__course_transcripts') }}
),

int_academic_records as (
    select * from {{ ref('int_ef3__student_academic_records') }}
)

select 
    stg_course_transcripts.*
from stg_course_transcripts
join int_academic_records
    on stg_course_transcripts.k_student_academic_record = int_academic_records.k_student_academic_record
qualify stg_course_transcripts.api_year = max(stg_course_transcripts.api_year) over (
    partition by stg_course_transcripts.k_student_academic_record
)
