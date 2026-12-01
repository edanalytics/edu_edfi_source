-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with base_student_ieps as (
    select * from {{ ref('base_ef3__student_ieps') }}
),

keyed as (
    select
        -- This hashes the same values, in the same order, as gen_skey('k_student_iep'),
        -- so references to an IEP from other resources always match this key.
        {{ dbt_utils.generate_surrogate_key(
            [
                'tenant_code',
                'api_year',
                'lower(ed_org_id)',
                'lower(iep_finalized_date::string::date)',
                'lower(student_iep_identifier)',
                'lower(student_unique_id)'
            ]
        ) }} as k_student_iep,
        {{ gen_skey('k_student') }},
        {{ gen_skey('k_student_xyear') }},
        {{ edorg_ref(annualize=False) }},
        api_year as school_year,
        base_student_ieps.*
        {{ extract_extension(model_name=this.name, flatten=True) }}
    from base_student_ieps
),

deduped as (
    {{
        dbt_utils.deduplicate(
            relation='keyed',
            partition_by='k_student_iep',
            order_by='last_modified_timestamp desc, pull_timestamp desc'
        )
    }}
)

select * from deduped
where not is_deleted
