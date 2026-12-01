-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with base_student_iep_goals as (
    select * from {{ ref('base_ef3__student_iep_goals') }}
),

keyed as (
    select
        {{ gen_skey('k_student_iep') }},
        {{ gen_skey('k_student', alt_ref='student_iep_reference') }},
        {{ gen_skey('k_student_xyear', alt_ref='student_iep_reference') }},
        api_year as school_year,
        base_student_iep_goals.*
        {{ extract_extension(model_name=this.name, flatten=True) }}
    from base_student_iep_goals
),

-- No other resource references a goal, so its key only needs to be unique within this model.
goal_keyed as (
    select
        {{ dbt_utils.generate_surrogate_key(['k_student_iep', 'lower(iep_goal_identifier)']) }} as k_student_iep_goal,
        keyed.*
    from keyed
),

deduped as (
    {{
        dbt_utils.deduplicate(
            relation='goal_keyed',
            partition_by='k_student_iep_goal',
            order_by='last_modified_timestamp desc, pull_timestamp desc'
        )
    }}
)

select * from deduped
where not is_deleted
