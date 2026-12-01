-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with student_iep_goals as (
    {{ source_edfi3('student_iep_goals') }}
),

renamed as (
    select
        -- generic columns
        tenant_code,
        api_year,
        pull_timestamp,
        last_modified_timestamp,
        file_row_number,
        filename,
        is_deleted,
        v:id::string as record_guid,
        ods_version,
        data_model_version,

        -- key columns
        v:iepGoalIdentifier::string                                  as iep_goal_identifier,
        v:studentIEPReference:educationOrganizationId::int           as ed_org_id,
        v:studentIEPReference:iepFinalizedDate::date                 as iep_finalized_date,
        v:studentIEPReference:studentIEPIdentifier::string           as student_iep_identifier,
        v:studentIEPReference:studentUniqueId::string                as student_unique_id,

        -- value columns
        v:iepGoalDetails::string                                     as iep_goal_details,
        v:achievementPeriod:beginDate::date                          as achievement_period_begin_date,
        v:achievementPeriod:endDate::date                            as achievement_period_end_date,

        -- descriptors
        {{ extract_descriptor('v:iepGoalTypeDescriptor::string') }} as iep_goal_type,

        -- references
        v:studentIEPReference as student_iep_reference,

        -- lists
        v:ideaEvents as v_idea_events,

        -- edfi extensions
        v:_ext as v_ext

    from student_iep_goals
)

select * from renamed
