-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with base_idea_events as (
    select * from {{ ref('base_ef3__idea_events') }}
),

keyed as (
    select
        -- This hashes the same values, in the same order, as gen_skey('k_idea_event'),
        -- so references to an IDEA event from other resources always match this key.
        {{ dbt_utils.generate_surrogate_key(
            [
                'tenant_code',
                'api_year',
                'lower(ed_org_id)',
                'lower(idea_event_identifier)',
                'lower(idea_event_type)',
                'lower(student_unique_id)'
            ]
        ) }} as k_idea_event,
        {{ gen_skey('k_student') }},
        {{ gen_skey('k_student_xyear') }},
        {{ edorg_ref(annualize=False) }},
        api_year as school_year,
        base_idea_events.*
        {{ extract_extension(model_name=this.name, flatten=True) }}
    from base_idea_events
),

deduped as (
    {{
        dbt_utils.deduplicate(
            relation='keyed',
            partition_by='k_idea_event',
            order_by='last_modified_timestamp desc, pull_timestamp desc'
        )
    }}
)

select * from deduped
where not is_deleted
