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
        {{ gen_skey('k_idea_event', alt_ref='idea.value:ideaEventReference') }},
        idea.value:ideaEventReference:ideaEventIdentifier::string                       as idea_event_identifier,
        {{ extract_descriptor('idea.value:ideaEventReference:ideaEventTypeDescriptor::string') }} as idea_event_type
    from stg_student_ieps
        {{ json_flatten('v_idea_events', 'idea') }}
)

select * from flattened
