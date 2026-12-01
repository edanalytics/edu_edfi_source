-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with stg_prescriptions as (
    select * from {{ ref('stg_ef3__student_iep_service_prescriptions') }}
),

flattened as (
    select
        tenant_code,
        api_year,
        school_year,
        k_student_iep_service_prescription,
        k_student_iep,
        k_student,
        k_student_xyear,
        {{ gen_skey('k_staff', alt_ref='staff.value:staffReference') }},
        staff.value:staffReference:staffUniqueId::string as staff_unique_id
    from stg_prescriptions
        {{ json_flatten('v_staffs', 'staff') }}
)

select * from flattened
