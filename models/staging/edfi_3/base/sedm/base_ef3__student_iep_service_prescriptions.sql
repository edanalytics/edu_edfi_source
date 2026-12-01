-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with student_iep_service_prescriptions as (
    {{ source_edfi3('student_iep_service_prescriptions') }}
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
        {{ extract_descriptor('v:servicePrescriptionDescriptor::string') }} as service_prescription,
        v:servicePrescriptionDate::date                                      as service_prescription_date,
        v:studentIEPReference:educationOrganizationId::int                   as ed_org_id,
        v:studentIEPReference:iepFinalizedDate::date                         as iep_finalized_date,
        v:studentIEPReference:studentIEPIdentifier::string                   as student_iep_identifier,
        v:studentIEPReference:studentUniqueId::string                        as student_unique_id,

        -- value columns
        v:beginDate::date   as begin_date,
        v:endDate::date     as end_date,
        v:duration::int     as duration,
        v:frequency::float  as frequency,

        -- descriptors
        {{ extract_descriptor('v:durationIntervalDescriptor::string') }}    as duration_interval,
        {{ extract_descriptor('v:frequencyIntervalDescriptor::string') }}   as frequency_interval,
        {{ extract_descriptor('v:serviceLocationTypeDescriptor::string') }} as service_location_type,

        -- references
        v:studentIEPReference as student_iep_reference,

        -- lists
        v:staffs     as v_staffs,
        v:ideaEvents as v_idea_events,

        -- edfi extensions
        v:_ext as v_ext

    from student_iep_service_prescriptions
)

select * from renamed
