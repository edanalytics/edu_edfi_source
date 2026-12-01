-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with applications as (
    {{ source_edfi3('applications') }}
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
        v:applicantProfileReference:applicantProfileIdentifier::string as applicant_profile_id,
        v:applicationIdentifier::string                                as application_id,
        v:educationOrganizationReference:educationOrganizationId::int  as ed_org_id,
        -- non-identity components
        v:educationOrganizationReference:link:rel::string      as ed_org_type,
        v:acceptedDate::date                                   as accepted_date,
        v:applicationDate::date                                as application_date,
        v:firstContactDate::date                               as first_contact_date,
        v:withdrawDate::date                                   as withdraw_date,
        v:currentEmployee::boolean                             as is_current_employee,
        v:openStaffPositionReference:requisitionNumber::string as requisition_number,
        -- descriptors
        {{ extract_descriptor('v:applicationStatusDescriptor::string') }}        as application_status,
        {{ extract_descriptor('v:academicSubjectDescriptor::string') }}          as academic_subject,
        {{ extract_descriptor('v:highNeedsAcademicSubjectDescriptor::string') }} as high_needs_academic_subject,
        {{ extract_descriptor('v:applicationSourceDescriptor::string') }}        as application_source,
        {{ extract_descriptor('v:hireStatusDescriptor::string') }}               as hire_status,
        {{ extract_descriptor('v:hiringSourceDescriptor::string') }}             as hiring_source,
        {{ extract_descriptor('v:withdrawReasonDescriptor::string') }}           as withdraw_reason,
        -- references
        v:applicantProfileReference      as applicant_profile_reference,
        v:educationOrganizationReference as education_organization_reference,
        v:openStaffPositionReference     as open_staff_position_reference,
        -- unnested lists
        v:recruitmentEventAttendances as v_recruitment_event_attendances,
        v:scoreResults                as v_score_results,
        v:terms                       as v_terms,
        -- edfi extensions
        v:_ext as v_ext
    from applications
)
select * from renamed
