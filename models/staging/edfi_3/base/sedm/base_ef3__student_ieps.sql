-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with student_ieps as (
    {{ source_edfi3('student_ieps') }}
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
        v:studentIEPIdentifier::string                                as student_iep_identifier,
        v:iepFinalizedDate::date                                      as iep_finalized_date,
        v:educationOrganizationReference:educationOrganizationId::int as ed_org_id,
        v:educationOrganizationReference:link:rel::string             as ed_org_type,
        v:studentReference:studentUniqueId::string                    as student_unique_id,

        -- value columns
        v:iepBeginDate::date                                          as iep_begin_date,
        v:iepEndDate::date                                            as iep_end_date,
        v:iepAmendedDate::date                                        as iep_amended_date,
        v:medicallyFragile::boolean                                   as is_medically_fragile,
        v:multiplyDisabled::boolean                                   as is_multiply_disabled,
        v:schoolHoursPerWeek::float                                   as school_hours_per_week,
        v:specialEducationHoursPerWeek::float                         as special_education_hours_per_week,

        -- descriptors
        {{ extract_descriptor('v:iepStatusDescriptor::string') }}               as iep_status,
        {{ extract_descriptor('v:reasonExitedDescriptor::string') }}            as reason_exited,
        {{ extract_descriptor('v:specialEducationSettingDescriptor::string') }} as special_education_setting,

        -- references
        v:educationOrganizationReference as education_organization_reference,
        v:studentReference               as student_reference,

        -- lists
        v:accommodations as v_accommodations,
        v:disabilities   as v_disabilities,
        v:ideaEvents     as v_idea_events,

        -- edfi extensions
        v:_ext as v_ext

    from student_ieps
)

select * from renamed
