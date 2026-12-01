-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with certification_exams as (
    {{ source_edfi3('certification_exams') }}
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
        v:certificationExamIdentifier::string as certification_exam_id,
        v:namespace::string                   as namespace,
        -- non-identity components
        v:certificationExamTitle::string                              as certification_exam_title,
        v:effectiveDate::date                                         as effective_date,
        v:endDate::date                                               as end_date,
        v:educationOrganizationReference:educationOrganizationId::int as ed_org_id,
        v:educationOrganizationReference:link:rel::string             as ed_org_type,
        -- descriptors
        {{ extract_descriptor('v:certificationExamTypeDescriptor::string') }} as certification_exam_type,
        -- references
        v:educationOrganizationReference as education_organization_reference
    from certification_exams
)
select * from renamed
