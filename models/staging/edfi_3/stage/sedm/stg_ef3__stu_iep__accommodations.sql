-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with stg_student_ieps as (
    select * from {{ ref('stg_ef3__student_ieps') }}
),

flattened as (
    select
        tenant_code,
        api_year,
        school_year,
        k_student_iep,
        k_student,
        k_student_xyear,
        {{ extract_descriptor('accom.value:accommodationDescriptor::string') }} as accommodation
    from stg_student_ieps
        {{ json_flatten('v_accommodations', 'accom') }}
)

select * from flattened
