package com.igot.cios.sso.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.igot.cios.dto.SBApiResponse;
import com.igot.cios.exception.CiosContentException;
import com.igot.cios.plugins.DataTransformUtility;
import com.igot.cios.sso.entity.SSOConfiguration;
import com.igot.cios.sso.repository.SsoRepository;
import com.igot.cios.util.Constants;
import com.igot.cios.util.PayloadValidation;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.*;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.*;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;
import org.w3c.dom.Document;


@Slf4j
@Service
public class SSOServiceImpl implements SSOService {

    private final DataTransformUtility dataTransformUtility;
    private final SsoRepository ssoRepository;
    private final ObjectMapper objectMapper;
    private final PayloadValidation payloadValidation;
    private final RestTemplate restTemplate;

    private static final String UUID_SCRIPT = """
    userId = user.id;
    parts = userId.split(':');
    parts[parts.length - 1];
    """;

    private static final String UUID_EMAIL_SCRIPT = """
    userId = user.id;
    parts = userId.split(':');
    lastPart = parts[parts.length - 1];
    lastPart + '@karmayogi.com';
""";

    @Autowired
    public SSOServiceImpl(
            DataTransformUtility dataTransformUtility,
            SsoRepository ssoRepository,
            ObjectMapper objectMapper,
            PayloadValidation payloadValidation,
            RestTemplate restTemplate
    ) {
        this.dataTransformUtility = dataTransformUtility;
        this.ssoRepository = ssoRepository;
        this.objectMapper = objectMapper;
        this.payloadValidation = payloadValidation;
        this.restTemplate = restTemplate;
    }

    @Override
    public SBApiResponse createSsoConfiguration(JsonNode ssoDetails, String partnerId) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_SSO_CREATE);
        if (ssoRepository.findById(partnerId).isPresent()) {
            response.getParams().setErrmsg("SSO configuration already exists for partner: " + partnerId);
            response.getParams().setStatus(Constants.FAILED);
            return response;
        }
        String missing = validateMandatoryFields(ssoDetails, "clientId", "partnerName", "ssoProtocol");
        if (StringUtils.isNoneBlank(missing)) {
            response.getParams().setErrmsg("Missing mandatory fields: " + missing);
            response.getParams().setStatus(Constants.FAILED);
            return response;
        }
        constructSsoDefaultPayload(ssoDetails);
        payloadValidation.validatePayload(Constants.SSO_CONFIGURATION_VALIDATION_FILE_JSON, ssoDetails);
        Timestamp currentTime = new Timestamp(System.currentTimeMillis());
        String token = dataTransformUtility.getAdminAccessToken();

        Map<String, Object> client = constructSsoPayload(ssoDetails, new HashMap<>(), token);
        String id = dataTransformUtility.createSsoConfiguration(token, client);
        if (StringUtils.isBlank(id)) {
            response.getParams().setErrmsg("Failed to create SSO configuration in Keycloak");
            response.getParams().setStatus(Constants.FAILED);
            return response;
        }
        ((ObjectNode) ssoDetails).put(Constants.SSO_ID, id);
        ((ObjectNode) ssoDetails).put(Constants.STATUS, true);
        ((ObjectNode) ssoDetails).put(Constants.CONFIGURATION, Constants.INCOMPLETE);
        SSOConfiguration configuration = new SSOConfiguration();
        configuration.setPartnerId(partnerId);
        configuration.setSsoData(ssoDetails);
        configuration.setCreatedOn(currentTime);
        configuration.setUpdatedOn(currentTime);
        SSOConfiguration savedResponse = ssoRepository.save(configuration);
        Map<String, Object> result = objectMapper.convertValue(
                savedResponse,
                new TypeReference<>() {
                }
        );
        response.setResult(result);
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    @Override
    public SBApiResponse updateSsoConfiguration(JsonNode ssoDetails, String partnerId) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_SSO_UPDATE);
        Optional<SSOConfiguration> existingOpt = ssoRepository.findById(partnerId);
        if (existingOpt.isEmpty()) {
            response.getParams().setErrmsg("SSO configuration not exists for partner: " + partnerId);
            response.getParams().setStatus(Constants.FAILED);
            return response;
        }
        if (ssoDetails.get(Constants.CONFIGURATION).asText().equalsIgnoreCase(Constants.COMPLETE)) {
            payloadValidation.validatePayload(Constants.FINAL_SSO_CONFIGURATION_VALIDATION_FILE_JSON, ssoDetails);
        }
        String missing = validateMandatoryFields(ssoDetails, Constants.SSO_ID);
        if (StringUtils.isNoneBlank(missing)) {
            response.getParams().setErrmsg("Missing mandatory fields: " + missing);
            response.getParams().setStatus(Constants.FAILED);
            return response;
        }
        payloadValidation.validatePayload(Constants.SSO_CONFIGURATION_VALIDATION_FILE_JSON, ssoDetails);
        Timestamp currentTime = new Timestamp(System.currentTimeMillis());
        String token = dataTransformUtility.getAdminAccessToken();
        Map<String, String> existingMapperIds = dataTransformUtility.getExistingMappers(token, ssoDetails.get(Constants.SSO_ID).asText());
        Map<String, Object> client = constructSsoPayload(ssoDetails, existingMapperIds, token);
        dataTransformUtility.updateSsoConfiguration(token, ssoDetails.get(Constants.SSO_ID).asText(), client);
        SSOConfiguration configuration = new SSOConfiguration();
        configuration.setPartnerId(partnerId);
        configuration.setSsoData(ssoDetails);
        configuration.setCreatedOn(existingOpt.get().getCreatedOn());
        configuration.setUpdatedOn(currentTime);
        SSOConfiguration savedResponse = ssoRepository.save(configuration);
        Map<String, Object> result = objectMapper.convertValue(
                savedResponse,
                new TypeReference<Map<String, Object>>() {
                }
        );
        response.setResult(result);
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    @Override
    public SBApiResponse readSsoConfiguration(String id) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_SSO_READ);
        SSOConfiguration configuration = ssoRepository.findById(id).orElse(null);
        if (configuration == null) {
            response.getParams().setErrmsg("SSO configuration not exists for partner: " + id);
            response.getParams().setStatus(Constants.FAILED);
            return response;
        }
        Map<String, Object> result = objectMapper.convertValue(
                configuration,
                new TypeReference<>() {
                }
        );
        response.setResult(result);
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    /**
     * Single entry point for both creating a brand-new LTI Keycloak client and updating an
     * existing one - which path runs is decided internally by whether a config already exists
     * for this partner, so callers (e.g. cb-pores-service's provider-update flow) don't need to
     * track Keycloak client state themselves.
     */
    @Override
    public SBApiResponse upsertLtiClient(JsonNode ltiDetails, String partnerId) {
        String missing = validateMandatoryFields(ltiDetails, Constants.CLIENT_ID, Constants.TOOL_ISSUER,
                Constants.DEEP_LINKING_URL, Constants.REDIRECT_LAUNCH_URL, Constants.TOOL_PUBLIC_JWKS_URL);
        Optional<SSOConfiguration> existingOpt = ssoRepository.findById(partnerId);
        boolean isUpdate = existingOpt.isPresent();
        SBApiResponse response = SBApiResponse.createDefaultResponse(
                isUpdate ? Constants.API_SSO_UPDATE : Constants.API_SSO_CREATE);
        if (StringUtils.isNotBlank(missing)) {
            response.getParams().setErrmsg(Constants.MISSING_MANDATORY_FIELDS + missing);
            response.getParams().setStatus(Constants.FAILED);
            return response;
        }

        String clientId = ltiDetails.get(Constants.CLIENT_ID).asText();
        String toolIssuer = ltiDetails.get(Constants.TOOL_ISSUER).asText();
        String deepLinkingUrl = ltiDetails.get(Constants.DEEP_LINKING_URL).asText();
        String redirectLaunchUrl = ltiDetails.get(Constants.REDIRECT_LAUNCH_URL).asText();
        String toolPublicJwksUrl = ltiDetails.get(Constants.TOOL_PUBLIC_JWKS_URL).asText();
        String rootUrl = resolveRootUrlFromIssuer(toolIssuer);

        String token = dataTransformUtility.getAdminAccessToken();
        Map<String, Object> client = constructLtiClientPayload(clientId, rootUrl, deepLinkingUrl, redirectLaunchUrl, toolPublicJwksUrl);

        Timestamp currentTime = new Timestamp(System.currentTimeMillis());
        Timestamp createdOn;
        String ssoId;
        if (isUpdate) {
            ssoId = existingOpt.get().getSsoData().path(Constants.SSO_ID).asText("");
            if (StringUtils.isBlank(ssoId)) {
                response.getParams().setErrmsg(Constants.MISSING_SSO_ID + Constants.FOR_PARTNER + partnerId);
                response.getParams().setStatus(Constants.FAILED);
                return response;
            }
            dataTransformUtility.updateSsoConfiguration(token, ssoId, client);
            createdOn = existingOpt.get().getCreatedOn();
        } else {
            ssoId = dataTransformUtility.createSsoConfiguration(token, client);
            if (StringUtils.isBlank(ssoId)) {
                response.getParams().setErrmsg(Constants.FAILED_TO_CREATE_LTI_CLIENT);
                response.getParams().setStatus(Constants.FAILED);
                return response;
            }
            createdOn = currentTime;
        }

        ((ObjectNode) ltiDetails).put(Constants.SSO_ID, ssoId);
        SSOConfiguration configuration = new SSOConfiguration();
        configuration.setPartnerId(partnerId);
        configuration.setSsoData(ltiDetails);
        configuration.setCreatedOn(createdOn);
        configuration.setUpdatedOn(currentTime);
        SSOConfiguration savedResponse = ssoRepository.save(configuration);
        Map<String, Object> result = objectMapper.convertValue(
                savedResponse,
                new TypeReference<Map<String, Object>>() {
                }
        );
        response.setResult(result);
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    /**
     * Keycloak issuer URLs here are {rootUrl}/auth/realms/{realm} - the client's own public-facing
     * rootUrl is everything before "/auth/", with no separate per-partner input needed for it.
     */
    private String resolveRootUrlFromIssuer(String toolIssuer) {
        int authIndex = toolIssuer.indexOf("/auth/");
        return authIndex > 0 ? toolIssuer.substring(0, authIndex) : toolIssuer;
    }

    /**
     * Mirrors the reference "lti-coursera" Keycloak client exactly (client-jwt + JWKS URL
     * authentication, the 4 AGS scopes as default client scopes, the same 5 protocol mappers) -
     * only the per-partner clientId/rootUrl/redirectUris/jwks.url vary.
     */
    private Map<String, Object> constructLtiClientPayload(String clientId, String rootUrl, String deepLinkingUrl,
                                                            String redirectLaunchUrl, String toolPublicJwksUrl) {
        Map<String, Object> client = new HashMap<>();
        client.put(Constants.CLIENT_ID, clientId);
        client.put(Constants.NAME, "");
        client.put(Constants.DESCRIPTION, "");
        client.put(Constants.ROOT_URL, rootUrl);
        client.put(Constants.ADMIN_URL, "");
        client.put(Constants.BASE_URL, Constants.ROOT_PATH);
        client.put(Constants.SURROGATE_AUTH_REQUIRED, false);
        client.put(Constants.ENABLED, true);
        client.put(Constants.ALWAYS_DISPLAY_IN_CONSOLE, false);
        client.put(Constants.CLIENT_AUTHENTICATOR_TYPE, Constants.CLIENT_AUTHENTICATOR_TYPE_CLIENT_JWT);
        client.put(Constants.REDIRECT_URIS, List.of(deepLinkingUrl, redirectLaunchUrl));
        client.put(Constants.WEB_ORIGINS, List.of(Constants.WILDCARD_ORIGIN));
        client.put(Constants.NOT_BEFORE, 0);
        client.put(Constants.BEARER_ONLY, false);
        client.put(Constants.CONSENT_REQUIRED, false);
        client.put(Constants.STANDARD_FLOW_ENABLED, true);
        client.put(Constants.IMPLICIT_FLOW_ENABLED, true);
        client.put(Constants.DIRECT_ACCESS_GRANTS_ENABLED, false);
        client.put(Constants.SERVICE_ACCOUNTS_ENABLED, true);
        client.put(Constants.PUBLIC_CLIENT, false);
        client.put(Constants.FRONTCHANNEL_LOGOUT, true);
        client.put(Constants.PROTOCOL, Constants.PROTOCOL_OPENID_CONNECT);

        Map<String, String> attrs = new HashMap<>();
        attrs.put(Constants.OIDC_CIBA_GRANT_ENABLED, Constants.FALSE);
        attrs.put(Constants.BACKCHANNEL_LOGOUT_SESSION_REQUIRED, Constants.TRUE);
        attrs.put(Constants.ATTRIBUTE_JWKS_URL, toolPublicJwksUrl);
        attrs.put(Constants.TOKEN_ENDPOINT_AUTH_SIGNING_ALG, Constants.SIGNING_ALG_RS256);
        attrs.put(Constants.OAUTH2_DEVICE_AUTHORIZATION_GRANT_ENABLED, Constants.FALSE);
        attrs.put(Constants.DISPLAY_ON_CONSENT_SCREEN, Constants.FALSE);
        attrs.put(Constants.USE_JWKS_URL, Constants.TRUE);
        attrs.put(Constants.BACKCHANNEL_LOGOUT_REVOKE_OFFLINE_TOKENS, Constants.FALSE);
        client.put(Constants.ATTRIBUTES, attrs);

        client.put(Constants.FULL_SCOPE_ALLOWED, true);
        client.put(Constants.NODE_RE_REGISTRATION_TIMEOUT, -1);

        client.put(Constants.DEFAULT_CLIENT_SCOPES, List.of(
                Constants.SCOPE_WEB_ORIGINS,
                Constants.SCOPE_LTI_AGS_LINEITEM_READONLY,
                Constants.SCOPE_LTI_AGS_RESULT_READONLY,
                Constants.SCOPE_LTI_AGS_SCORE,
                Constants.SCOPE_LTI_AGS_LINEITEM,
                Constants.SCOPE_ROLES,
                Constants.SCOPE_PROFILE,
                Constants.SCOPE_EMAIL
        ));
        client.put(Constants.OPTIONAL_CLIENT_SCOPES, List.of(
                Constants.SCOPE_ADDRESS, Constants.SCOPE_PHONE, Constants.SCOPE_OFFLINE_ACCESS, Constants.SCOPE_MICROPROFILE_JWT));

        client.put(Constants.PROTOCOL_MAPPERS, buildLtiProtocolMappers());
        return client;
    }

    private List<Map<String, Object>> buildLtiProtocolMappers() {
        List<Map<String, Object>> mappers = new ArrayList<>();
        mappers.add(sessionNoteMapper(Constants.MAPPER_NAME_CLIENT_IP_ADDRESS, Constants.SESSION_NOTE_CLIENT_ADDRESS, Constants.SESSION_NOTE_CLIENT_ADDRESS));
        mappers.add(userAttributeMapper(Constants.MAPPER_NAME_EMAIL, Constants.USER_ATTRIBUTE_SAML_EMAIL, Constants.CLAIM_NAME_EMAIL));
        mappers.add(sessionNoteMapper(Constants.MAPPER_NAME_CLIENT_ID, Constants.SESSION_NOTE_CLIENT_ID, Constants.SESSION_NOTE_CLIENT_ID));
        mappers.add(ltiClaimsMapper());
        mappers.add(sessionNoteMapper(Constants.MAPPER_NAME_CLIENT_HOST, Constants.SESSION_NOTE_CLIENT_HOST, Constants.SESSION_NOTE_CLIENT_HOST));
        return mappers;
    }

    private Map<String, Object> sessionNoteMapper(String name, String userSessionNote, String claimName) {
        Map<String, Object> mapper = new HashMap<>();
        mapper.put(Constants.NAME, name);
        mapper.put(Constants.PROTOCOL, Constants.PROTOCOL_OPENID_CONNECT);
        mapper.put(Constants.PROTOCOL_MAPPER, Constants.PROTOCOL_MAPPER_SESSION_NOTE);
        mapper.put(Constants.CONSENT_REQUIRED, false);
        Map<String, String> config = new HashMap<>();
        config.put(Constants.CONFIG_USER_SESSION_NOTE, userSessionNote);
        config.put(Constants.CONFIG_INTROSPECTION_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_ID_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_ACCESS_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_CLAIM_NAME, claimName);
        config.put(Constants.CONFIG_JSON_TYPE_LABEL, Constants.JSON_TYPE_STRING);
        mapper.put(Constants.CONFIG, config);
        return mapper;
    }

    private Map<String, Object> userAttributeMapper(String name, String userAttribute, String claimName) {
        Map<String, Object> mapper = new HashMap<>();
        mapper.put(Constants.NAME, name);
        mapper.put(Constants.PROTOCOL, Constants.PROTOCOL_OPENID_CONNECT);
        mapper.put(Constants.PROTOCOL_MAPPER, Constants.PROTOCOL_MAPPER_USER_ATTRIBUTE);
        mapper.put(Constants.CONSENT_REQUIRED, false);
        Map<String, String> config = new HashMap<>();
        config.put(Constants.CONFIG_INTROSPECTION_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_USERINFO_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_USER_ATTRIBUTE, userAttribute);
        config.put(Constants.CONFIG_ID_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_LIGHTWEIGHT_CLAIM, Constants.FALSE);
        config.put(Constants.CONFIG_ACCESS_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_CLAIM_NAME, claimName);
        config.put(Constants.CONFIG_JSON_TYPE_LABEL, Constants.JSON_TYPE_STRING);
        mapper.put(Constants.CONFIG, config);
        return mapper;
    }

    private Map<String, Object> ltiClaimsMapper() {
        Map<String, Object> mapper = new HashMap<>();
        mapper.put(Constants.NAME, Constants.MAPPER_NAME_LTI_CLAIMS);
        mapper.put(Constants.PROTOCOL, Constants.PROTOCOL_OPENID_CONNECT);
        mapper.put(Constants.PROTOCOL_MAPPER, Constants.PROTOCOL_MAPPER_LTI_CLAIMS);
        mapper.put(Constants.CONSENT_REQUIRED, false);
        Map<String, String> config = new HashMap<>();
        config.put(Constants.CONFIG_ID_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_LIGHTWEIGHT_CLAIM, Constants.FALSE);
        config.put(Constants.CONFIG_ACCESS_TOKEN_CLAIM, Constants.TRUE);
        config.put(Constants.CONFIG_USERINFO_TOKEN_CLAIM, Constants.TRUE);
        mapper.put(Constants.CONFIG, config);
        return mapper;
    }

    private String validateMandatoryFields(JsonNode node, String... fields) {
        List<String> missing = new ArrayList<>();
        for (String f : fields) {
            if (!node.hasNonNull(f) || node.get(f).asText().isBlank()) {
                missing.add(f);
            }
        }
        return missing.isEmpty() ? null : String.join(", ", missing);
    }


    private Map<String, Object> constructSsoPayload(JsonNode ssoDetails, Map<String, String> existingMapperIds, String token) {
        Map<String, Object> client = new HashMap<>();
        client.put(Constants.CLIENT_ID, ssoDetails.get(Constants.CLIENT_ID));
        client.put(Constants.NAME, ssoDetails.get(Constants.PARTNER_NAME));
        client.put(Constants.ENABLED, ssoDetails.path(Constants.STATUS).asBoolean(true));
        client.put(Constants.PROTOCOL, ssoDetails.get(Constants.SSO_PROTOCOL));
        client.put(Constants.ROOT_URL, ssoDetails.get(Constants.ROOT_URL));
        client.put(
                Constants.REDIRECT_URIS,
                objectMapper.convertValue(
                        ssoDetails.get(Constants.VALID_REDIRECT_URL),
                        List.class
                )
        );
        client.put(Constants.DEFAULT_CLIENT_SCOPES, List.of("web-origins"));
        client.put(Constants.OPTIONAL_CLIENT_SCOPES, Collections.emptyList());
        Map<String, String> attrs = new HashMap<>();
        attrs.put(Constants.SAML_ASSERTION_CONSUMER_URL_POST, ssoDetails.path(Constants.ACS_URL).asText(""));
        attrs.put(Constants.SAML_ASSERTION_CONSUMER_URL_REDIRECT, ssoDetails.path(Constants.ACS_URL).asText(""));
        attrs.put(Constants.SAML_ASSERTION_SIGNATURE, ssoDetails.get(Constants.SIGN_ASSERTIONS).asText());
        attrs.put(Constants.SAML_CLIENT_SIGNATURE, ssoDetails.get(Constants.CLIENT_SIGNATURE_REQUIRED).asText());
        attrs.put(Constants.SAML_ENCRYPT, ssoDetails.get(Constants.ENCRYPT_ASSERTIONS).asText());
        attrs.put(Constants.SAML_SIGNATURE_ALGORITHM, ssoDetails.get(Constants.SIGNATURE_ALGORITHM).asText());
        attrs.put(Constants.ATTRIBUTES_SAML_AUTHSTATEMENT, ssoDetails.get(Constants.INCLUDE_AUTH_STATEMENT).asText());
        attrs.put(Constants.ATTRIBUTES_SAML_SERVER_SIGNATURE, ssoDetails.get(Constants.SIGN_DOCUMENTS).asText());
        attrs.put(Constants.ATTRIBUTES_SAML_SERVER_SIGNATURE_KEYINFO, ssoDetails.get(Constants.OPTIMIZE_REDIRECT_SIGNING_KEYLOOKUP).asText());
        attrs.put(Constants.ATTRIBUTES_SAML_SERVER_SIGNATURE_KEY, ssoDetails.get(Constants.SAML_SIGNATURE_KEY_NAME).asText());
        attrs.put(Constants.SAML_FORCE_POST_BINDING, ssoDetails.get(Constants.FORCE_POST_BINDING).asText());
        attrs.put(Constants.SAML_FORCE_NAME_ID_FORMAT, ssoDetails.get(Constants.FORCE_NAMEID_FORMAT).asText());
        attrs.put(Constants.SAML_NAME_ID_FORMAT, ssoDetails.get(Constants.NAMEID_FORMAT).asText());

        client.put(Constants.ATTRIBUTES, attrs);

        List<Map<String, Object>> mappers = new ArrayList<>();
        JsonNode mapperNode = ssoDetails.path(Constants.MAPPERS);
        if (mapperNode.isObject()) {
            mapperNode.fields().forEachRemaining(entry -> {
                String mapperName = entry.getKey();
                String mapperValue = entry.getValue().asText();

                mappers.add(
                        buildDynamicMapper(mapperName, mapperValue, existingMapperIds)
                );
            });
        }

        client.put(Constants.PROTOCOL_MAPPERS, mappers);

        if(StringUtils.isNotBlank(ssoDetails.path(Constants.SSO_ID).asText())){
            for (Map<String, Object> mapper : mappers) {
                if (mapper.containsKey(Constants.ID)) {
                    dataTransformUtility.updateProtocolMapper(
                            token,
                            ssoDetails.get(Constants.SSO_ID).asText(),
                            mapper
                    );
                } else {
                    dataTransformUtility.createProtocolMapper(
                            token,
                            ssoDetails.get(Constants.SSO_ID).asText(),
                            mapper
                    );
                }
            }
        }

        return client;
    }

    private Map<String, Object> buildDynamicMapper(
            String mapperName,
            String mapperValue,
            Map<String, String> existingMapperIds
    ) {
        // CASE 1: uuid → uuid from userId
        if (Constants.UUID.equalsIgnoreCase(mapperValue)) {
            return buildScriptMapper(
                    mapperName,
                    mapperName,
                    UUID_SCRIPT,
                    existingMapperIds
            );
        }

        // CASE 2: uuid@karmayogi.com → email constructed from uuid
        if (Constants.UUID_EMAIL.equalsIgnoreCase(mapperValue)) {
            return buildScriptMapper(
                    mapperName,
                    mapperName,
                    UUID_EMAIL_SCRIPT,
                    existingMapperIds
            );
        }

        // CASE 3: userFullName → User Property Mapper
        if (Constants.USER_FULLNAME.equalsIgnoreCase(mapperValue)) {
            return buildUserPropertyMapper(
                    mapperName,
                    Constants.FIRSTNAME_KEY,
                    existingMapperIds
            );
        }

        // CASE 4: literal value (anonymous karmayogi, etc.)
        return buildScriptMapper(
                mapperName,
                mapperName,
                "'" + mapperValue + "'",
                existingMapperIds
        );
    }

    private Map<String, Object> buildScriptMapper(
            String name,
            String attributeName,
            String script,
            Map<String, String> existingMapperIds
    ) {
        Map<String, Object> mapper = new HashMap<>();

        if (existingMapperIds.containsKey(name)) {
            mapper.put(Constants.ID, existingMapperIds.get(name));
        }

        mapper.put(Constants.NAME, name);
        mapper.put(Constants.PROTOCOL, Constants.SAML);
        mapper.put(Constants.PROTOCOL_MAPPER, Constants.SAML_JAVASCRIPT_MAPPER);
        mapper.put(Constants.CONSENT_REQUIRED, false);

        Map<String, String> config = new HashMap<>();
        config.put(Constants.SINGLE, Constants.TRUE);
        config.put(Constants.ATTRIBUTE_NAME, attributeName);
        config.put(Constants.ATTRIBUTE_NAMEFORMAT, Constants.BASIC);
        config.put(Constants.SCRIPT, script);

        mapper.put(Constants.CONFIG, config);
        return mapper;
    }

    private Map<String, Object> buildUserPropertyMapper(
            String name,
            String userProperty,
            Map<String, String> existingMapperIds
    ) {
        Map<String, Object> mapper = new HashMap<>();

        if (existingMapperIds.containsKey(name)) {
            mapper.put(Constants.ID, existingMapperIds.get(name));
        }

        mapper.put(Constants.NAME, name);
        mapper.put(Constants.PROTOCOL, Constants.SAML);
        mapper.put(Constants.PROTOCOL_MAPPER, Constants.SAML_USER_PROPERTY_MAPPER);
        mapper.put(Constants.CONSENT_REQUIRED, false);

        Map<String, String> config = new HashMap<>();
        config.put(Constants.USER_ATTRIBUTE, userProperty);
        config.put(Constants.ATTRIBUTE_NAME, name);
        config.put(Constants.FRIENDLY_NAME, name);
        config.put(Constants.ATTRIBUTE_NAMEFORMAT, Constants.BASIC);

        mapper.put(Constants.CONFIG, config);
        return mapper;
    }

    private void constructSsoDefaultPayload(JsonNode ssoDetails) {
        ObjectNode ssoData = (ObjectNode) ssoDetails;
        ssoData.put(Constants.INCLUDE_AUTH_STATEMENT, ssoDetails.path(Constants.INCLUDE_AUTH_STATEMENT).asBoolean(true));
        ssoData.put(Constants.SIGN_DOCUMENTS, ssoDetails.path(Constants.SIGN_DOCUMENTS).asBoolean(true));
        ssoData.put(Constants.OPTIMIZE_REDIRECT_SIGNING_KEYLOOKUP, ssoDetails.path(Constants.OPTIMIZE_REDIRECT_SIGNING_KEYLOOKUP).asBoolean(true));
        ssoData.put(Constants.SIGN_ASSERTIONS, ssoDetails.path(Constants.SIGN_ASSERTIONS).asBoolean(true));
        ssoData.put(Constants.SIGNATURE_ALGORITHM, ssoDetails.path(Constants.SIGNATURE_ALGORITHM).asText(Constants.RSA_SHA256));
        ssoData.put(Constants.SAML_SIGNATURE_KEY_NAME, ssoDetails.path(Constants.SAML_SIGNATURE_KEY_NAME).asText(Constants.CERT_SUBJECT));
        ssoData.put(Constants.FORCE_POST_BINDING, ssoDetails.path(Constants.FORCE_POST_BINDING).asBoolean(true));
        ssoData.put(Constants.ENCRYPT_ASSERTIONS, ssoDetails.path(Constants.ENCRYPT_ASSERTIONS).asBoolean(false));
        ssoData.put(Constants.FORCE_NAMEID_FORMAT, ssoDetails.path(Constants.FORCE_NAMEID_FORMAT).asBoolean(true));
        ssoData.put(Constants.CLIENT_SIGNATURE_REQUIRED, ssoDetails.path(Constants.CLIENT_SIGNATURE_REQUIRED).asBoolean(false));
        ssoData.put(Constants.NAMEID_FORMAT, ssoDetails.path(Constants.NAMEID_FORMAT).asText(Constants.USERNAME));
        ssoData.put(Constants.ROOT_URL, ssoDetails.path(Constants.ROOT_URL).asText(ssoDetails.path(Constants.ACS_URL).asText()));
        JsonNode redirectUrlNode = ssoDetails.path(Constants.VALID_REDIRECT_URL);
        ArrayNode redirectUrls = redirectUrlNode.isArray()
                ? (ArrayNode) redirectUrlNode
                : objectMapper.createArrayNode()
                .add(redirectUrlNode.asText(ssoDetails.path(Constants.ACS_URL).asText()));

        ssoData.set(Constants.VALID_REDIRECT_URL, redirectUrls);
    }

    @Override
    public SBApiResponse testSamlConfiguration(JsonNode request) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_SSO_TEST);

        String ssoId = request.path(Constants.SSO_ID).asText("");
        String courseDeeplink = request.path(Constants.COURSE_DEEPLINK).asText("");

        if (StringUtils.isBlank(ssoId)) {
            return failedResponse(response, Constants.MISSING_SSO_ID);
        }

        if (StringUtils.isBlank(courseDeeplink)) {
            return failedResponse(response, Constants.MISSING_COURSE_DEEPLINK);
        }

        if (!courseDeeplink.startsWith(Constants.HTTP) && !courseDeeplink.startsWith("https://")) {
            return failedResponse(response, Constants.INVALID_COURSE_DEEPLINK);
        }

        try {
            String token = dataTransformUtility.getAdminAccessToken();
            JsonNode client = dataTransformUtility.getSsoConfigurationFromKeycloak(token, ssoId);

            if (Objects.isNull(client) || client.isEmpty()) {
                return failedResponse(response, Constants.SP_NOTFOUND_IN_KEYCLOAK);
            }

            String protocol = client.path(Constants.PROTOCOL).asText("");
            if (!Constants.SAML.equalsIgnoreCase(protocol)) {
                return failedResponse(response, Constants.CLIENT_PROTOCOL_NOT_SAML);
            }

            JsonNode attributes = client.path(Constants.ATTRIBUTES);
            String acsUrl = attributes.path(Constants.SAML_ASSERTION_CONSUMER_URL_POST).asText("");

            if (StringUtils.isBlank(acsUrl)) {
                return failedResponse(response, Constants.MISSING_ASC_URL);
            }

            if (!isCourseDeeplinkMatchingSpDomain(client, courseDeeplink)) {
                return failedResponse(response, Constants.COURSE_DEEPLINK_MISMATCH);
            }

            Map<String, Object> validationResult = checkAndValidateSaml(courseDeeplink, client);

            Map<String, Object> result = new HashMap<>();
            result.put(Constants.SSO_ID, ssoId);
            result.put(Constants.COURSE_DEEPLINK, courseDeeplink);

            boolean isSuccess = (boolean) validationResult.getOrDefault(Constants.SUCCESS, Constants.ACTIVE_STATUS);
            response.setResult(result);
            if (isSuccess) {
                response.getParams().setStatus(Constants.SUCCESS);
                response.setResponseCode(HttpStatus.OK);
            } else {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErrmsg((String) validationResult.get(Constants.MESSAGE));
                response.setResponseCode(HttpStatus.BAD_REQUEST);
            }

        } catch (Exception e) {
            return failedResponse(response, "Exception while testing SAML: " + e.getMessage());
        }

        return response;
    }


    private boolean isCourseDeeplinkMatchingSpDomain(JsonNode client, String courseDeeplink) {
        try {
            URI deeplinkUri = URI.create(courseDeeplink);
            String deeplinkHost = deeplinkUri.getHost();

            JsonNode redirectUris = client.path(Constants.REDIRECT_URIS);
            if (redirectUris.isArray()) {
                for (JsonNode redirectUri : redirectUris) {
                    URI r = URI.create(redirectUri.asText());
                    String redirectHost = r.getHost();

                    if (deeplinkHost.equalsIgnoreCase(redirectHost)) return true;
                    if (deeplinkHost.endsWith("." + redirectHost)) return true;
                }
            }
        } catch (Exception e) {
            return false;
        }
        return false;
    }

    private Map<String, Object> checkAndValidateSaml(String courseDeeplink, JsonNode client) {
        Map<String, Object> validationResult = new HashMap<>();
        try {
            HttpHeaders headers = new HttpHeaders();
            headers.setCacheControl(CacheControl.noCache());
            headers.set(Constants.USER_AGENT, Constants.MOZILLA);

            ResponseEntity<String> resp = restTemplate.exchange(
                    courseDeeplink,
                    HttpMethod.GET,
                    new HttpEntity<>(headers),
                    String.class
            );
            if (!resp.getStatusCode().is2xxSuccessful() || resp.getBody() == null) {
                validationResult.put(Constants.SUCCESS, false);
                validationResult.put(Constants.MESSAGE, Constants.SP_SAML_FORM_NOTFOUND + resp.getStatusCode());
                return validationResult;
            }

            String body = resp.getBody();

            if (Objects.isNull(body)) {
                validationResult.put(Constants.SUCCESS, false);
                validationResult.put(Constants.MESSAGE, Constants.RESPOND_BODY_NULL);
                return validationResult;
            }

            if (!body.contains(Constants.SAML_REQUEST)) {
                validationResult.put(Constants.SUCCESS, false);
                validationResult.put(Constants.MESSAGE, Constants.SAML_REQUEST_NOTFOUND);
                return validationResult;
            }

            org.jsoup.nodes.Document doc = org.jsoup.Jsoup.parse(body);
            org.jsoup.nodes.Element form = doc.selectFirst(Constants.FORM);
            org.jsoup.nodes.Element samlInput = doc.selectFirst(Constants.INPUT_SAMLREQUEST);

            if (form == null || samlInput == null) {
                validationResult.put(Constants.SUCCESS, false);
                validationResult.put(Constants.MESSAGE, Constants.MISSING_SAML);
                return validationResult;
            }

            String actionUrl = form.attr(Constants.ACTION);
            String samlRequest = samlInput.attr(Constants.VALUE);

            if (StringUtils.isBlank(actionUrl) || StringUtils.isBlank(samlRequest)) {
                validationResult.put(Constants.SUCCESS, false);
                validationResult.put(Constants.MESSAGE, Constants.INVALID_SAML);
                return validationResult;
            }
            return validateSamlRequest(samlRequest, client);

        } catch (Exception e) {
            log.error("Exception during SP SAML validation: ", e.getMessage());
            validationResult.put(Constants.SUCCESS, Constants.ACTIVE_STATUS);
            validationResult.put(Constants.MESSAGE, Constants.SP_REDIRECT_EXCEPTION + e.getMessage());
        }
        return validationResult;
    }

    private Map<String, Object> validateSamlRequest(String samlRequest, JsonNode client) {
        Map<String, Object> validationResult = new HashMap<>();
        try {
            String xml = dataTransformUtility.inflateAndDecode(samlRequest);

            DocumentBuilderFactory f = DocumentBuilderFactory.newInstance();
            f.setNamespaceAware(true);
            Document doc = f.newDocumentBuilder()
                    .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));

            String issuer = "";
            if (doc.getElementsByTagNameNS(Constants.ASTERIC, Constants.ISSUER).getLength() > 0) {
                issuer = doc.getElementsByTagNameNS(Constants.ASTERIC, Constants.ISSUER).item(0).getTextContent();
            }
            String expectedClientId = client.path(Constants.CLIENT_ID).asText();
            if (StringUtils.isBlank(issuer)) {
                validationResult.put(Constants.SUCCESS, false);
                validationResult.put(Constants.MESSAGE, Constants.SAML_REQUEST_MISSING);
                return validationResult;
            }

            if (!issuer.equals(expectedClientId)) {
                validationResult.put(Constants.SUCCESS, false);
                validationResult.put(Constants.MESSAGE, Constants.ISSUER_MISMATCH + expectedClientId + ", Found: " + issuer);
                return validationResult;
            }
            validationResult.put(Constants.SUCCESS, true);
            validationResult.put(Constants.MESSAGE, Constants.VALID_SAML_REQUEST + issuer);
            return validationResult;

        } catch (Exception e) {
            log.error("Exception during SAML request validation: ", e.getMessage());
            validationResult.put(Constants.SUCCESS, false);
            validationResult.put(Constants.MESSAGE, Constants.SAML_REQUEST_PARSE_FAILED + e.getMessage());
            return validationResult;
        }
    }

    private SBApiResponse failedResponse(SBApiResponse response, String errorMessage) {
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErrmsg(errorMessage);
        response.setResponseCode(HttpStatus.BAD_REQUEST);
        return response;
    }


}
