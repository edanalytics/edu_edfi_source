-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{ config(materialized='table') }}

-- Districts can resend historical school years into newer ODSs, so staging holds one row per record per API year.
-- This model keeps every record from the newest API year that sent a record for each student and school year,
-- and nothing from older API years, so ODSs are never mixed inside a student year.
-- A student year that only an older ODS sent is still kept, because the newest year is found per student year.
-- Deleted rows are already removed in staging, so if a newer ODS deletes its whole copy, the older copy comes back.
with stg_academic_records as (
    select * from {{ ref('stg_ef3__student_academic_records') }}
)

select * from stg_academic_records
qualify api_year = max(api_year) over (
    partition by tenant_code, k_student_xyear, school_year
)
