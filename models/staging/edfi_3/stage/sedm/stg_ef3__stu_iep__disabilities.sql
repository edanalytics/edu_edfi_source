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
        {{ extract_descriptor('disab.value:disabilityDescriptor::string') }}                        as disability_type,
        {{ extract_descriptor('disab.value:disabilityDeterminationSourceTypeDescriptor::string') }} as disability_source_type,
        disab.value:disabilityDiagnosis::string                                                     as disability_diagnosis,
        disab.value:orderOfDisability::int                                                          as order_of_disability,
        disab.value:designations                                                                    as v_designations
    from stg_student_ieps
        {{ json_flatten('v_disabilities', 'disab') }}
)

select * from flattened
