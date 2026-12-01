-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with stg_deliveries as (
    select * from {{ ref('stg_ef3__student_iep_service_deliveries') }}
),

flattened as (
    select
        tenant_code,
        api_year,
        school_year,
        k_student_iep_service_delivery,
        k_student_iep,
        k_student,
        k_student_xyear,
        -- Providers can be outside staff with no staff record, so k_staff is null for them.
        {{ gen_skey('k_staff', alt_ref='prov.value:staffReference') }},
        prov.value:firstName::string                                                    as provider_first_name,
        prov.value:middleName::string                                                   as provider_middle_name,
        prov.value:lastSurname::string                                                  as provider_last_surname,
        prov.value:providerCode::string                                                 as provider_code,
        prov.value:primaryProvider::boolean                                             as is_primary_provider,
        {{ extract_descriptor('prov.value:serviceProviderTypeDescriptor::string') }}    as service_provider_type
    from stg_deliveries
        {{ json_flatten('v_providers', 'prov') }}
)

select * from flattened
