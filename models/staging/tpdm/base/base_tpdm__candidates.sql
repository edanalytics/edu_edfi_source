-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with candidates as (
    {{ source_edfi3('candidates') }}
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

        v:id::string                                         as record_guid,
        v:candidateIdentifier::string                        as candidate_id,
        v:personReference:personId::string                   as person_id,
        v:firstName::string                                  as first_name,
        v:lastSurname::string                                as last_name,
        v:middleName::string                                 as middle_name,
        v:maidenName::string                                 as maiden_name,
        v:generationCodeSuffix::string                       as generation_code_suffix,
        v:personalTitlePrefix::string                        as personal_title_prefix,
        v:preferredFirstName::string                         as preferred_first_name,
        v:preferredLastSurname::string                       as preferred_last_name,
        v:birthCity::string                                  as birth_city,
        v:birthDate::date                                    as birth_date,
        v:birthInternationalProvince::string                 as birth_international_province,
        v:dateEnteredUS::date                                as date_entered_us,
        v:displacementStatus::string                         as displacement_status,
        v:firstGenerationStudent::boolean                    as is_first_generation_student,
        v:genderIdentity::string                             as gender_identity,
        v:hispanicLatinoEthnicity::boolean                   as has_hispanic_latino_ethnicity,
        v:multipleBirthStatus::boolean                       as is_multiple_birth,
        v:tuitionCost::float                                 as tuition_cost,
        v:backgroundCheck:backgroundCheckRequestedDate::date as background_check_requested_date,
        v:backgroundCheck:backgroundCheckCompletedDate::date as background_check_completed_date,
        v:backgroundCheck:fingerprint::boolean               as has_completed_fingerprint,
        -- descriptors
        {{ extract_descriptor('v:sexDescriptor::string') }}                                                   as sex,
        {{ extract_descriptor('v:birthSexDescriptor::string', 'sexDescriptor') }}                             as birth_sex,
        {{ extract_descriptor('v:birthStateAbbreviationDescriptor::string', 'stateAbbreviationDescriptor') }} as birth_state,
        {{ extract_descriptor('v:birthCountryDescriptor::string', 'countryDescriptor') }}                     as birth_country,
        {{ extract_descriptor('v:englishLanguageExamDescriptor::string' )}}                                   as english_language_exam,
        {{ extract_descriptor('v:limitedEnglishProficiencyDescriptor::string' )}}                             as lep_code,
        {{ extract_descriptor('v:economicDisadvantageDescriptor::string') }}                                  as economic_disadvantage,
        {{ extract_descriptor('v:previousCareerDescriptor::string') }}                                        as previous_career,
        {{ extract_descriptor('v:backgroundCheck:backgroundCheckStatusDescriptor::string') }}                 as background_check_status,
        {{ extract_descriptor('v:backgroundCheck:backgroundCheckTypeDescriptor::string') }}                   as background_check_type,
        -- unflattened lists
        v:addresses                       as v_addresses,
        v:characteristics                 as v_characteristics,
        v:disabilities                    as v_disabilities,
        v:electronicMails                 as v_emails,
        v:eppProgramDegrees               as v_epp_program_degrees,
        v:indicators                      as v_indicators,
        v:internationalAddresses          as v_international_addresses,
        v:languages                       as v_languages,
        v:otherNames                      as v_other_names,
        v:personalIdentificationDocuments as v_personal_identification_documents,
        v:races                           as v_races,
        v:telephones                      as v_telephones,
        -- references
        v:personReference as person_reference,
        -- edfi extensions
        v:_ext as v_ext
    from candidates
)
select * from renamed
