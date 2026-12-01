-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with fieldwork_experiences as (
    {{ source_edfi3('fieldwork_experiences') }}
),
renamed as (
    select
        tenant_code,
        api_year,
        pull_timestamp,
        last_modified_timestamp,
        file_row_number,
        filename,
        is_deleted,

        v:id::string as record_guid,
        -- identity components
        v:beginDate::date                          as begin_date,
        v:fieldworkIdentifier::string              as fieldwork_id,
        v:studentReference:studentUniqueId::string as student_unique_id,
        -- non-identity components
        v:educatorPreparationProgramReference:educationOrganizationId::int as ed_org_id,
        v:educatorPreparationProgramReference:link:rel::string             as ed_org_type,
        v:endDate::date                                                    as end_date,
        v:hoursCompleted::float                                            as hours_completed,
        v:coteaching:coteachingBeginDate::date                             as coteaching_begin_date,
        v:coteaching:coteachingEndDate::date                               as coteaching_end_date,
        v:schoolReference:schoolId::int                                    as school_id,
        -- descriptors
        {{ extract_descriptor('v:fieldworkTypeDescriptor::string') }} as fieldwork_type,
        -- references
        v:educatorPreparationProgramReference as educator_preparation_program_reference,
        v:schoolReference                     as school_reference,
        v:studentReference                    as student_reference
    from fieldwork_experiences
)
select * from renamed
