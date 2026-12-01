-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with student_iep_service_deliveries as (
    {{ source_edfi3('student_iep_service_deliveries') }}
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
        v:iepServiceDeliveryIdentifier::string                            as iep_service_delivery_identifier,
        v:serviceDeliveryDate::date                                       as service_delivery_date,
        {{ extract_descriptor('v:serviceDeliveryDescriptor::string') }}   as service_delivery,
        v:studentIEPReference:educationOrganizationId::int                as ed_org_id,
        v:studentIEPReference:iepFinalizedDate::date                      as iep_finalized_date,
        v:studentIEPReference:studentIEPIdentifier::string                as student_iep_identifier,
        v:studentIEPReference:studentUniqueId::string                     as student_unique_id,

        -- references
        v:studentIEPReference                    as student_iep_reference,
        v:studentIEPServicePrescriptionReference as student_iep_service_prescription_reference,

        -- lists
        v:providers  as v_providers,
        v:ideaEvents as v_idea_events,

        -- edfi extensions
        v:_ext as v_ext

    from student_iep_service_deliveries
)

select * from renamed
