package com.igot.cios.lti.service;

import com.bazaarvoice.jolt.JsonUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.igot.cios.dto.SBApiResponse;
import com.igot.cios.plugins.DataTransformUtility;
import com.igot.cios.util.CbServerProperties;
import com.igot.cios.util.Constants;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.igot.common.auth.AccessTokenValidator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import org.springframework.web.util.UriUtils;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.io.InputStream;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@Slf4j
@Service
public class LtiServiceImpl implements LtiService {

    private static final int MAX_REDIRECT_HOPS = 3;
    private static final int CONNECTION_TIMEOUT_MS = 5000;
    private static final List<String> MANDATORY_SCORE_FIELDS = List.of(Constants.BODY_USER_ID,
            Constants.LTI_SCORE_TIMESTAMP, Constants.ACTIVITY_PROGRESS, Constants.GRADING_PROGRESS);
    private static final Pattern PARTNER_CODE_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,100}$");

    private final DataTransformUtility dataTransformUtility;
    private final RestTemplate restTemplate;
    private final AccessTokenValidator accessTokenValidator;
    private final DeepLinkingJwtVerifier deepLinkingJwtVerifier;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final CbServerProperties cbServerProperties;

    @Autowired
    public LtiServiceImpl(DataTransformUtility dataTransformUtility, RestTemplate restTemplate,
                          AccessTokenValidator accessTokenValidator, DeepLinkingJwtVerifier deepLinkingJwtVerifier,
                          KafkaTemplate<String, String> kafkaTemplate, CbServerProperties cbServerProperties) {
        this.dataTransformUtility = dataTransformUtility;
        this.restTemplate = restTemplate;
        this.accessTokenValidator = accessTokenValidator;
        this.deepLinkingJwtVerifier = deepLinkingJwtVerifier;
        this.kafkaTemplate = kafkaTemplate;
        this.cbServerProperties = cbServerProperties;
    }

    @Override
    public SBApiResponse testOidcConnection(String partnerCode, String loginHint, String messageHint) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_LTI_OIDC_TEST);
        if (StringUtils.isBlank(partnerCode)) {
            return failedResponse(response, Constants.MISSING_PARTNER_CODE, HttpStatus.BAD_REQUEST);
        }

        List<String> failureReasons = new ArrayList<>();
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.PARTNER_CODE, partnerCode);

        JsonNode ltiConfig = null;
        String configFailure;
        try {
            JsonNode partnerResult = dataTransformUtility.fetchPartnerInfoUsingApi(partnerCode);
            JsonNode partnerData = partnerResult.path(Constants.DATA);
            ltiConfig = partnerData.path(Constants.LTI_CONFIGURATION);
            configFailure = validateConfiguration(partnerData, ltiConfig, partnerCode);
        } catch (Exception e) {
            log.error("LtiServiceImpl::testOidcConnection: failed to fetch partner details for {}", partnerCode, e);
            configFailure = Constants.PARTNER_NOT_FOUND + partnerCode;
        }

        if (configFailure == null) {
            String oidcLoginInitiationUrl = ltiConfig.path(Constants.OIDC_LOGIN_INITIATION_URL).asText("");
            String targetLinkUri = ltiConfig.path(Constants.REDIRECT_LAUNCH_URL).asText("");
            String clientId = ltiConfig.path(Constants.CLIENT_ID).asText("");
            String deploymentId = ltiConfig.path(Constants.DEPLOYMENT_ID).asText("");
            String toolIssuer = ltiConfig.path(Constants.TOOL_ISSUER).asText("");

            String resolvedLoginHint = StringUtils.defaultIfBlank(loginHint, Constants.DEFAULT_LTI_LOGIN_HINT);

            String oidcLoginUrl = UriComponentsBuilder.fromUriString(oidcLoginInitiationUrl)
                    .queryParam(Constants.ISS, toolIssuer)
                    .queryParam(Constants.LOGIN_HINT, resolvedLoginHint)
                    .queryParam(Constants.TARGET_LINK_URI, targetLinkUri)
                    .queryParam(Constants.CLIENT_ID_QUERY_PARAM, clientId)
                    .queryParam(Constants.LTI_DEPLOYMENT_ID, deploymentId)
                    .queryParam(Constants.LTI_MESSAGE_HINT, StringUtils.defaultIfBlank(messageHint, Constants.DEFAULT_LTI_MESSAGE_HINT))
                    .build()
                    .encode()
                    .toUriString();

            String reachabilityFailure = checkToolReachability(oidcLoginUrl, clientId, toolIssuer, partnerCode);
            if (reachabilityFailure != null) {
                failureReasons.add(reachabilityFailure);
            }

            String discoveryFailure = checkPlatformOidcDiscovery(toolIssuer);
            if (discoveryFailure != null) {
                failureReasons.add(discoveryFailure);
            }
        } else {
            failureReasons.add(configFailure);
        }

        response.setResult(result);
        if (failureReasons.isEmpty()) {
            response.getParams().setStatus(Constants.SUCCESS);
            response.getParams().setErrmsg(Constants.ALL_CHECKS_PASSED);
        } else {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErrmsg(String.join("; ", failureReasons));
        }
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    /**
     * Check 1 - validates the partner's LTI configuration: protocol/version,
     * presence and HTTPS-URL-validity of the fields needed to build an OIDC
     * login-initiation request. Pure data validation, no network calls.
     * Returns null when valid, otherwise the failure reason.
     */
    private String validateConfiguration(JsonNode partnerData, JsonNode ltiConfig, String partnerCode) {
        if (!Constants.LTI.equalsIgnoreCase(partnerData.path(Constants.PROTOCOL).asText(""))) {
            return Constants.PARTNER_PROTOCOL_NOT_LTI + partnerCode;
        }
        if (ltiConfig.isMissingNode() || ltiConfig.isNull()) {
            return Constants.LTI_CONFIGURATION_NOT_FOUND + partnerCode;
        }
        if (!Constants.LTI_VERSION_1_3.equals(ltiConfig.path(Constants.LTI_VERSION).asText(""))) {
            return Constants.UNSUPPORTED_LTI_VERSION + partnerCode;
        }

        String oidcLoginInitiationUrl = ltiConfig.path(Constants.OIDC_LOGIN_INITIATION_URL).asText("");
        if (StringUtils.isBlank(oidcLoginInitiationUrl)) {
            return Constants.MISSING_OIDC_LOGIN_INITIATION_URL + partnerCode;
        }
        if (!isValidHttpsUrl(oidcLoginInitiationUrl)) {
            return Constants.INVALID_OIDC_LOGIN_INITIATION_URL + partnerCode;
        }

        if (StringUtils.isBlank(ltiConfig.path(Constants.CLIENT_ID).asText(""))) {
            return Constants.MISSING_CLIENT_ID + partnerCode;
        }
        if (StringUtils.isBlank(ltiConfig.path(Constants.DEPLOYMENT_ID).asText(""))) {
            return Constants.MISSING_DEPLOYMENT_ID + partnerCode;
        }

        String targetLinkUri = ltiConfig.path(Constants.REDIRECT_LAUNCH_URL).asText("");
        if (StringUtils.isBlank(targetLinkUri) || !isValidHttpsUrl(targetLinkUri)) {
            return Constants.MISSING_REDIRECT_LAUNCH_URL + partnerCode;
        }

        String toolIssuer = ltiConfig.path(Constants.TOOL_ISSUER).asText("");
        if (StringUtils.isBlank(toolIssuer)) {
            return Constants.MISSING_TOOL_ISSUER + partnerCode;
        }
        if (!isValidHttpsUrl(toolIssuer)) {
            return Constants.INVALID_TOOL_ISSUER + partnerCode;
        }

        return null;
    }

    private boolean isValidHttpsUrl(String url) {
        try {
            URI uri = URI.create(url);
            return Constants.HTTPS_SCHEME.equalsIgnoreCase(uri.getScheme()) && StringUtils.isNotBlank(uri.getHost());
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Check 2 - walks the tool's OIDC login-initiation redirect chain WITHOUT following
     * redirects automatically, and WITHOUT ever hitting the platform's own auth endpoint
     * (that leg depends on the caller's browser session and can't be verified from the
     * backend). Distinguishes DNS/TLS/timeout/connection failures from the tool being
     * reachable but responding unexpectedly (4xx/5xx, or a 3xx to the wrong place).
     * Returns null when the tool redirects correctly, otherwise the failure reason.
     */
    private String checkToolReachability(String oidcLoginUrl, String clientId, String issuer, String partnerCode) {
        String issuerHost = URI.create(issuer).getHost();

        Map<String, String> cookieJar = new HashMap<>();
        String currentUrl = oidcLoginUrl;
        for (int hop = 0; hop < MAX_REDIRECT_HOPS; hop++) {
            HttpURLConnection connection = null;
            try {
                URL url = new URL(currentUrl);
                InetAddress address = resolveAddress(url.getHost());
                if (isDisallowedAddress(address)) {
                    log.error("LtiServiceImpl::checkToolReachability: refusing to connect to disallowed host {} for partner {}", url.getHost(), partnerCode);
                    return Constants.DISALLOWED_HOST + url.getHost();
                }

                connection = openConnection(currentUrl);
                if (!cookieJar.isEmpty()) {
                    connection.setRequestProperty("Cookie", buildCookieHeader(cookieJar));
                }

                int status = connection.getResponseCode();
                captureCookies(connection, cookieJar);
                String location = connection.getHeaderField("Location");

                if (status >= 400) {
                    return Constants.TOOL_REJECTED_REQUEST;
                }
                if (status < 300 || StringUtils.isBlank(location)) {
                    return Constants.UNEXPECTED_RESPONSE_PREFIX + status + Constants.UNEXPECTED_RESPONSE_GUIDANCE + partnerCode;
                }

                String locationHost = URI.create(location).getHost();
                String locationClientId = UriComponentsBuilder.fromUriString(location).build().getQueryParams().getFirst(Constants.CLIENT_ID_QUERY_PARAM);
                if (issuerHost.equalsIgnoreCase(locationHost) && clientId.equals(locationClientId)) {
                    return null;
                }
                currentUrl = location;
            } catch (UnknownHostException e) {
                return Constants.DNS_RESOLUTION_FAILED + partnerCode;
            } catch (SSLException e) {
                return Constants.TLS_HANDSHAKE_FAILED + partnerCode;
            } catch (SocketTimeoutException e) {
                return Constants.CONNECTION_TIMED_OUT + partnerCode;
            } catch (ConnectException e) {
                return Constants.CONNECTION_REFUSED + partnerCode;
            } catch (IOException | IllegalArgumentException e) {
                log.error("LtiServiceImpl::checkToolReachability: failed to reach OIDC login endpoint for partner {}", partnerCode, e);
                return Constants.OIDC_CONNECTION_TEST_FAILED + partnerCode;
            } finally {
                if (connection != null) {
                    connection.disconnect();
                }
            }
        }
        return Constants.MAX_REDIRECTS_EXCEEDED + partnerCode;
    }

    /**
     * Moodle's login-initiation cookie-check hop requires the session/cookiecheck
     * cookies set on the first redirect to be sent back on the second request -
     * without them it silently falls through to a plain 200 instead of continuing
     * the redirect chain. HttpURLConnection doesn't carry cookies across separate
     * connections, so this is tracked manually for the lifetime of one check.
     */
    private void captureCookies(HttpURLConnection connection, Map<String, String> cookieJar) {
        for (Map.Entry<String, List<String>> header : connection.getHeaderFields().entrySet()) {
            if (header.getKey() != null && header.getKey().equalsIgnoreCase("Set-Cookie")) {
                for (String setCookie : header.getValue()) {
                    String nameValue = setCookie.split(";", 2)[0].trim();
                    int separatorIndex = nameValue.indexOf('=');
                    if (separatorIndex > 0) {
                        cookieJar.put(nameValue.substring(0, separatorIndex), nameValue.substring(separatorIndex + 1));
                    }
                }
            }
        }
    }

    private String buildCookieHeader(Map<String, String> cookieJar) {
        return cookieJar.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue())
                .collect(Collectors.joining("; "));
    }

    static boolean isDisallowedAddress(InetAddress address) {
        return address.isLoopbackAddress() || address.isLinkLocalAddress()
                || address.isSiteLocalAddress() || address.isAnyLocalAddress()
                || address.isMulticastAddress();
    }

    /**
     * Check 3 - fetches the platform's (Keycloak) OIDC discovery document and JWKS using
     * plain HTTPS requests (no admin credentials needed). Confirms the discovery document
     * is internally consistent and the JWKS is well-formed. Does NOT prove the custom LTI
     * claims Moodle expects are actually produced - that requires a real launch.
     * Returns null when valid, otherwise the failure reason.
     */
    private String checkPlatformOidcDiscovery(String issuer) {
        String discoveryUrl = issuer + Constants.WELL_KNOWN_OPENID_CONFIGURATION_PATH;
        JsonNode discoveryDoc;
        try {
            discoveryDoc = restTemplate.getForObject(discoveryUrl, JsonNode.class);
        } catch (Exception e) {
            log.error("LtiServiceImpl::checkPlatformOidcDiscovery: failed to fetch discovery document from {} (toolIssuer={})", discoveryUrl, issuer, e);
            return Constants.OIDC_DISCOVERY_UNREACHABLE;
        }
        if (discoveryDoc == null || discoveryDoc.isMissingNode() || discoveryDoc.isNull()) {
            log.error("LtiServiceImpl::checkPlatformOidcDiscovery: empty/invalid response from {} (toolIssuer={})", discoveryUrl, issuer);
            return Constants.OIDC_DISCOVERY_INVALID_RESPONSE;
        }

        String discoveredIssuer = discoveryDoc.path(Constants.OIDC_ISSUER_FIELD).asText("");
        if (StringUtils.isBlank(discoveredIssuer)) {
            log.error("LtiServiceImpl::checkPlatformOidcDiscovery: no issuer field in response from {} (toolIssuer={}): {}", discoveryUrl, issuer, discoveryDoc);
            return Constants.OIDC_DISCOVERY_MISSING_ISSUER;
        }
        if (!issuer.equals(discoveredIssuer)) {
            log.error("LtiServiceImpl::checkPlatformOidcDiscovery: issuer mismatch, toolIssuer={} discoveredIssuer={}", issuer, discoveredIssuer);
            return Constants.OIDC_DISCOVERY_ISSUER_MISMATCH_EXPECTED + issuer
                    + Constants.OIDC_DISCOVERY_ISSUER_MISMATCH_FOUND + discoveredIssuer;
        }

        String authorizationEndpoint = discoveryDoc.path(Constants.AUTHORIZATION_ENDPOINT).asText("");
        String tokenEndpoint = discoveryDoc.path(Constants.TOKEN_ENDPOINT).asText("");
        String jwksUri = discoveryDoc.path(Constants.JWKS_URI).asText("");
        if (StringUtils.isBlank(authorizationEndpoint) || StringUtils.isBlank(tokenEndpoint) || StringUtils.isBlank(jwksUri)) {
            return Constants.OIDC_DISCOVERY_MISSING_ENDPOINTS;
        }

        JsonNode jwks;
        try {
            jwks = restTemplate.getForObject(jwksUri, JsonNode.class);
        } catch (Exception e) {
            log.error("LtiServiceImpl::checkPlatformOidcDiscovery: failed to fetch JWKS from {}", jwksUri, e);
            return Constants.OIDC_JWKS_UNREACHABLE;
        }
        JsonNode keys = jwks != null ? jwks.path(Constants.KEYS) : null;
        if (keys == null || !keys.isArray() || keys.isEmpty()) {
            return Constants.OIDC_JWKS_EMPTY;
        }
        for (JsonNode key : keys) {
            if (StringUtils.isBlank(key.path(Constants.KTY).asText("")) || StringUtils.isBlank(key.path(Constants.KID).asText(""))) {
                return Constants.OIDC_JWKS_MALFORMED_KEY;
            }
        }
        return null;
    }

    private SBApiResponse failedResponse(SBApiResponse response, String errorMessage, HttpStatus httpStatus) {
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErrmsg(errorMessage);
        response.setResponseCode(httpStatus);
        return response;
    }

    InetAddress resolveAddress(String host) throws UnknownHostException {
        return InetAddress.getByName(host);
    }

    HttpURLConnection openConnection(String urlString) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) new URL(urlString).openConnection();
        connection.setInstanceFollowRedirects(false);
        connection.setRequestMethod("GET");
        connection.setConnectTimeout(CONNECTION_TIMEOUT_MS);
        connection.setReadTimeout(CONNECTION_TIMEOUT_MS);
        return connection;
    }

    /**
     * API 1 - builds the Tool's OIDC login-initiation URL for an LTI 1.3 Deep Linking launch and returns it
     * as {@code deeplinkUrl}. The partner's stored configuration is validated first. Nothing is persisted:
     * the frontend simply navigates to the returned URL.
     */
    @Override
    public SBApiResponse initiateDeepLinking(String partnerCode, String userToken) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_LTI_DEEP_LINKING_INITIATE);
        if (StringUtils.isBlank(partnerCode)) {
            return failedResponse(response, Constants.MISSING_PARTNER_CODE, HttpStatus.BAD_REQUEST);
        }
        // The admin's identity comes from the verified user token, never from a client-supplied user id.
        String userId = accessTokenValidator.fetchUserIdFromAccessToken(userToken);
        if (StringUtils.isBlank(userId)) {
            return failedResponse(response, Constants.AUTHENTICATED_USER_NOT_FOUND, HttpStatus.UNAUTHORIZED);
        }

        JsonNode partnerResult;
        try {
            partnerResult = dataTransformUtility.fetchPartnerInfoUsingApi(partnerCode);
        } catch (RuntimeException e) {
            log.error("LtiServiceImpl::initiateDeepLinking: failed to fetch partner details for {}", partnerCode, e);
            return failedResponse(response, Constants.PARTNER_SERVICE_UNAVAILABLE, HttpStatus.BAD_GATEWAY);
        }
        JsonNode partner = partnerResult == null ? MissingNode.getInstance() : partnerResult;
        JsonNode partnerData = partner.path(Constants.DATA);
        if (StringUtils.isBlank(partner.path(Constants.ID).asText("")) || partnerData.isMissingNode() || partnerData.isNull()) {
            return failedResponse(response, Constants.PARTNER_NOT_FOUND + partnerCode, HttpStatus.NOT_FOUND);
        }

        JsonNode ltiConfig = partnerData.path(Constants.LTI_CONFIGURATION);
        String configFailure = deepLinkingConfigFailure(partnerData, ltiConfig, partnerCode);
        if (configFailure != null) {
            return failedResponse(response, configFailure, HttpStatus.BAD_REQUEST);
        }

        String deepLinkUrl;
        try {
            deepLinkUrl = buildDeepLinkingLoginUrl(DeepLinkingConfig.from(ltiConfig), partnerCode, userId);
        } catch (IllegalArgumentException e) {
            log.error("LtiServiceImpl::initiateDeepLinking: failed to build the login initiation URL for partner {}", partnerCode, e);
            return failedResponse(response, Constants.DEEP_LINK_URL_BUILD_FAILED + partnerCode, HttpStatus.INTERNAL_SERVER_ERROR);
        }

        log.info("LtiServiceImpl::initiateDeepLinking: deep linking URL built for partner {}", partnerCode);
        response.put(Constants.DEEP_LINK_URL, deepLinkUrl);
        return response;
    }

    /**
     * Reuses the OIDC-test configuration checks (protocol, version, login URL, clientId, deploymentId,
     * redirectLaunchUrl, issuer) and adds what only Deep Linking needs: the Tool's deepLinkingUrl, which
     * becomes target_link_uri, and its JWKS URL, without which the Tool's response could never be verified.
     */
    private String deepLinkingConfigFailure(JsonNode partnerData, JsonNode ltiConfig, String partnerCode) {
        String failure = validateConfiguration(partnerData, ltiConfig, partnerCode);
        if (failure != null) {
            return failure;
        }
        failure = httpsUrlFailure(ltiConfig.path(Constants.DEEP_LINKING_URL).asText(""),
                Constants.MISSING_DEEP_LINKING_URL, Constants.INVALID_DEEP_LINKING_URL, partnerCode);
        if (failure != null) {
            return failure;
        }
        return httpsUrlFailure(ltiConfig.path(Constants.TOOL_PUBLIC_JWKS_URL).asText(""),
                Constants.MISSING_TOOL_PUBLIC_JWKS_URL, Constants.INVALID_TOOL_PUBLIC_JWKS_URL, partnerCode);
    }

    private String httpsUrlFailure(String url, String missingMessage, String invalidMessage, String partnerCode) {
        if (StringUtils.isBlank(url)) {
            return missingMessage + partnerCode;
        }
        return isValidHttpsUrl(url) ? null : invalidMessage + partnerCode;
    }

    /**
     * Third-party-initiated OIDC login request. Values are percent-encoded strictly (UriUtils.encode) and
     * appended to the partner's own URL unchanged (build(true)), so neither '+', '&' and '=' inside a value
     * nor an already-encoded partner URL can be corrupted.
     */
    private String buildDeepLinkingLoginUrl(DeepLinkingConfig config, String partnerCode, String userId) {
        return UriComponentsBuilder.fromUriString(config.oidcLoginInitiationUrl())
                .queryParam(Constants.ISS, encode(config.platformIssuer()))
                .queryParam(Constants.LOGIN_HINT, encode(userId))
                .queryParam(Constants.TARGET_LINK_URI, encode(config.deepLinkingUrl()))
                .queryParam(Constants.CLIENT_ID_QUERY_PARAM, encode(config.clientId()))
                .queryParam(Constants.LTI_DEPLOYMENT_ID, encode(config.deploymentId()))
                .queryParam(Constants.LTI_MESSAGE_HINT, encode(Constants.LTI_DEEPLINK_HINT_PREFIX + partnerCode))
                .build(true)
                .toUriString();
    }

    /**
     * Receives the Tool's signed Deep Linking response. The partner code arrives both as a request
     * param and inside the signed {@code data} claim; the verifier requires the two to agree. Nothing
     * is stored yet - the validated selected item is returned, mapped to iGOT content by the shared Jolt spec.
     */
    @Override
    public SBApiResponse handleDeepLinkingReturn(String jwt, String partnerCode) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_LTI_DEEPLINK_RETURN);
        try {
            validateIncomingRequest(jwt, partnerCode);
        } catch (LtiReturnException e) {
            return failedResponse(response, e.getMessage(), e.getStatus());
        }

        JsonNode partnerResult;
        try {
            partnerResult = dataTransformUtility.fetchPartnerInfoUsingApi(partnerCode);
        } catch (RuntimeException e) {
            log.error("LtiServiceImpl::handleDeepLinkingReturn: failed to fetch partner details for {}", partnerCode, e);
            return failedResponse(response, Constants.PARTNER_SERVICE_UNAVAILABLE, HttpStatus.BAD_GATEWAY);
        }
        JsonNode partner = partnerResult == null ? MissingNode.getInstance() : partnerResult;
        JsonNode partnerData = partner.path(Constants.DATA);
        if (StringUtils.isBlank(partner.path(Constants.ID).asText("")) || partnerData.isMissingNode() || partnerData.isNull()) {
            return failedResponse(response, Constants.PARTNER_NOT_FOUND + partnerCode, HttpStatus.NOT_FOUND);
        }
        JsonNode ltiConfig = partnerData.path(Constants.LTI_CONFIGURATION);
        String configFailure = returnConfigFailure(partnerData, ltiConfig, partnerCode);
        if (configFailure != null) {
            return failedResponse(response, configFailure, HttpStatus.BAD_REQUEST);
        }
        try {
            JsonNode contentItems = deepLinkingJwtVerifier.verifyAndExtractItems(jwt, partnerCode,
                    ltiConfig.path(Constants.CLIENT_ID).asText(""),
                    ltiConfig.path(Constants.DEPLOYMENT_ID).asText(""),
                    ltiConfig.path(Constants.TOOL_ISSUER).asText(""),
                    ltiConfig.path(Constants.TOOL_PUBLIC_JWKS_URL).asText(""));
            log.info("LtiServiceImpl::handleDeepLinkingReturn: verified a Deep Linking response for partner {}", partnerCode);
            response.put(Constants.PARTNER_CODE, partnerCode);
            response.put(Constants.CONTENT_DATA, mapItemWithSpecFromFile(contentItems.get(0), partnerCode));
            return response;
        } catch (LtiReturnException e) {
            log.error("LtiServiceImpl::handleDeepLinkingReturn: rejected response for partner {}: {}", partnerCode, e.getMessage());
            return failedResponse(response, e.getMessage(), e.getStatus());
        } catch (RuntimeException e) {
            log.error("LtiServiceImpl::handleDeepLinkingReturn: unexpected failure for partner {}", partnerCode, e);
            return failedResponse(response, Constants.DEEPLINK_PROCESSING_FAILED, HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Turns the verified item into iGOT content, using the shared Jolt spec at
     * {@code resources/Transformation/LtiDeepLinkingContent.json}, so the caller receives content in iGOT
     * format and not the Tool's own shape. The verifier guarantees the response holds exactly one item,
     * so a single mapped item is returned.
     *
     * @throws LtiReturnException with status 500 when the spec file cannot be read, or 400 when the spec
     *                            cannot be applied or does not produce a {@code content} object
     */
    private JsonNode mapItemWithSpecFromFile(JsonNode rawItem, String partnerCode) {
        List<Object> chainrSpec = loadDeepLinkingChainrSpec(partnerCode);
        return mapItemWithSpec(rawItem, chainrSpec, partnerCode);
    }

    private List<Object> loadDeepLinkingChainrSpec(String partnerCode) {
        try (InputStream in = getClass().getResourceAsStream(Constants.LTI_DEEPLINKING_CONTENT_TRANSFORM_FILE)) {
            if (in == null) {
                throw new LtiReturnException(HttpStatus.INTERNAL_SERVER_ERROR, Constants.TRANSFORM_SPEC_MISSING + partnerCode);
            }
            return JsonUtils.jsonToList(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new LtiReturnException(HttpStatus.INTERNAL_SERVER_ERROR, Constants.TRANSFORM_SPEC_MISSING + partnerCode);
        }
    }

    private JsonNode mapItemWithSpec(JsonNode rawItem, List<Object> chainrSpec, String partnerCode) {
        JsonNode mappedItem;
        try {
            mappedItem = dataTransformUtility.transformData(rawItem, chainrSpec);
        } catch (RuntimeException e) {
            log.error("LtiServiceImpl::mapItemWithSpec: the spec of partner {} could not be applied", partnerCode, e);
            throw new LtiReturnException(HttpStatus.BAD_REQUEST, Constants.TRANSFORM_SPEC_FAILED + partnerCode);
        }
        if (mappedItem == null || !mappedItem.path(Constants.CONTENT).isObject()) {
            throw new LtiReturnException(HttpStatus.BAD_REQUEST, Constants.TRANSFORM_NO_CONTENT_OBJECT + partnerCode);
        }
        return mappedItem;
    }

    /**
     * Rejects a return call whose {@code JWT} or {@code partnerCode} is missing, oversized or malformed, before anything is fetched.
     */
    private void validateIncomingRequest(String jwt, String partnerCode) {
        if (StringUtils.isBlank(jwt)) {
            throw new LtiReturnException(HttpStatus.BAD_REQUEST, Constants.MISSING_JWT);
        }
        if (jwt.length() > Constants.MAX_DEEPLINK_JWT_LENGTH) {
            throw new LtiReturnException(HttpStatus.BAD_REQUEST, Constants.DEEPLINK_JWT_TOO_LONG);
        }
        if (StringUtils.isBlank(partnerCode)) {
            throw new LtiReturnException(HttpStatus.BAD_REQUEST, Constants.MISSING_PARTNER_CODE);
        }
        if (!PARTNER_CODE_PATTERN.matcher(partnerCode).matches()) {
            throw new LtiReturnException(HttpStatus.BAD_REQUEST, Constants.INVALID_PARTNER_CODE);
        }
    }

    /**
     * What verifying a Tool's response needs from the partner's stored LTI configuration.
     */
    private String returnConfigFailure(JsonNode partnerData, JsonNode ltiConfig, String partnerCode) {
        if (!Constants.LTI.equalsIgnoreCase(partnerData.path(Constants.PROTOCOL).asText(""))) {
            return Constants.PARTNER_PROTOCOL_NOT_LTI + partnerCode;
        }
        if (ltiConfig.isMissingNode() || ltiConfig.isNull()) {
            return Constants.LTI_CONFIGURATION_NOT_FOUND + partnerCode;
        }
        if (!Constants.LTI_VERSION_1_3.equals(ltiConfig.path(Constants.LTI_VERSION).asText(""))) {
            return Constants.UNSUPPORTED_LTI_VERSION + partnerCode;
        }
        if (StringUtils.isBlank(ltiConfig.path(Constants.CLIENT_ID).asText(""))) {
            return Constants.MISSING_CLIENT_ID + partnerCode;
        }
        if (StringUtils.isBlank(ltiConfig.path(Constants.DEPLOYMENT_ID).asText(""))) {
            return Constants.MISSING_DEPLOYMENT_ID + partnerCode;
        }
        String failure = httpsUrlFailure(ltiConfig.path(Constants.TOOL_ISSUER).asText(""),
                Constants.MISSING_TOOL_ISSUER, Constants.INVALID_TOOL_ISSUER, partnerCode);
        if (failure != null) {
            return failure;
        }
        return httpsUrlFailure(ltiConfig.path(Constants.TOOL_PUBLIC_JWKS_URL).asText(""),
                Constants.MISSING_TOOL_PUBLIC_JWKS_URL, Constants.INVALID_TOOL_PUBLIC_JWKS_URL, partnerCode);
    }

    /**
     * Accepts a Tool's score report. A report that lacks a mandatory value is refused with 400. A valid report that
     * does not say the course is completed and fully graded is skipped with a 200 and an explanation. Only a
     * completed and fully graded report is queued, untouched, for the enrolment service to process. It is keyed by
     * the learner's user id so that one learner's reports are handled in order, and the call returns once Kafka has
     * acknowledged it, so a Kafka outage is visible to the Tool instead of silently losing the report.
     */
    @Override
    public SBApiResponse submitProgress(String contentId, JsonNode body) {
        SBApiResponse response = SBApiResponse.createDefaultResponse(Constants.API_LTI_SCORES);
        try {
            validateScoreReport(contentId, body);
            if (!isCompletedAndFullyGraded(body)) {
                String activityProgress = textOf(body, Constants.ACTIVITY_PROGRESS);
                String gradingProgress = textOf(body, Constants.GRADING_PROGRESS);
                log.info("LtiServiceImpl::submitProgress: skipped the report of user {} for course {}: activity progress is {} and grading progress is {}, so the course is not completed yet",
                        userIdOf(body), contentId, activityProgress, gradingProgress);
                response.put(Constants.RESPONSE_KEY, Constants.SCORE_SKIPPED.formatted(activityProgress, gradingProgress));
                return response;
            }
            publishScoreReport(userIdOf(body), buildScoreReport(contentId, body));
            response.put(Constants.RESPONSE_KEY, Constants.SCORE_RECEIVED);
            return response;
        } catch (LtiReturnException e) {
            return failedResponse(response, e.getMessage(), e.getStatus());
        }
    }

    /** Checks only what the request itself carries, so that no other service is needed to answer. */
    private void validateScoreReport(String contentId, JsonNode body) {
        requireScoreValue(contentId, Constants.CONTENTID);
        if (body == null || !body.isObject()) {
            throw refusedScoreReport(Constants.INVALID_SCORE_BODY);
        }
        for (String field : MANDATORY_SCORE_FIELDS) {
            requireScoreValue(textOf(body, field), field);
        }
    }

    private void requireScoreValue(String value, String field) {
        if (StringUtils.isBlank(value)) {
            throw refusedScoreReport(Constants.MISSING_SCORE_FIELD + field);
        }
    }

    private LtiReturnException refusedScoreReport(String reason) {
        log.warn("LtiServiceImpl::submitProgress: refused the score report: {}", reason);
        return new LtiReturnException(HttpStatus.BAD_REQUEST, reason);
    }

    private boolean isCompletedAndFullyGraded(JsonNode body) {
        return Constants.ACTIVITY_COMPLETED.equalsIgnoreCase(textOf(body, Constants.ACTIVITY_PROGRESS))
                && Constants.GRADING_FULLY_GRADED.equalsIgnoreCase(textOf(body, Constants.GRADING_PROGRESS));
    }

    private String textOf(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isValueNode() && !value.isNull() ? value.asText().trim() : "";
    }

    private ObjectNode buildScoreReport(String contentId, JsonNode body) {
        ObjectNode scoreReport = JsonNodeFactory.instance.objectNode();
        scoreReport.put(Constants.CONTENTID, contentId);
        scoreReport.set(Constants.LTI_SCORE_BODY, body);
        scoreReport.put(Constants.LTI_SCORE_RECEIVED_AT, Instant.now().toString());
        return scoreReport;
    }

    private String userIdOf(JsonNode body) {
        return StringUtils.trimToNull(textOf(body, Constants.BODY_USER_ID));
    }

    private void publishScoreReport(String userId, ObjectNode scoreReport) {
        String topic = cbServerProperties.getLtiCourseProgressReportTopic();
        String contentId = scoreReport.path(Constants.CONTENTID).asText();
        try {
            kafkaTemplate.send(topic, userId, scoreReport.toString())
                    .get(Constants.KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("LtiServiceImpl::publishScoreReport: interrupted while sending the report of user {} for course {} to topic {}, the Tool must send it again",
                    userId, contentId, topic, e);
            throw new LtiReturnException(HttpStatus.INTERNAL_SERVER_ERROR, Constants.SCORE_RECEIVE_FAILED);
        } catch (ExecutionException | TimeoutException e) {
            log.error("LtiServiceImpl::publishScoreReport: Kafka did not confirm the report of user {} for course {} on topic {} within {} seconds, the Tool must send it again",
                    userId, contentId, topic, Constants.KAFKA_SEND_TIMEOUT_SECONDS, e);
            throw new LtiReturnException(HttpStatus.INTERNAL_SERVER_ERROR, Constants.SCORE_RECEIVE_FAILED);
        }
        log.info("LtiServiceImpl::publishScoreReport: report of user {} for course {} queued on topic {}",
                userId, contentId, topic);
    }

    private static String encode(String value) {
        return UriUtils.encode(value, StandardCharsets.UTF_8);
    }

    /**
     * Values for the login-initiation request. platformIssuer is the stored {@code toolIssuer} field: despite
     * its name it holds the iGOT/Keycloak realm issuer (cb-pores fills it from lti.tool.issuer, and the OIDC test
     * validates it against Keycloak's discovery document). The Tool's own issuer is not stored and not needed.
     */
    private record DeepLinkingConfig(String oidcLoginInitiationUrl, String deepLinkingUrl, String platformIssuer,
                                     String clientId, String deploymentId) {

        static DeepLinkingConfig from(JsonNode ltiConfig) {
            return new DeepLinkingConfig(
                    ltiConfig.path(Constants.OIDC_LOGIN_INITIATION_URL).asText(""),
                    ltiConfig.path(Constants.DEEP_LINKING_URL).asText(""),
                    ltiConfig.path(Constants.TOOL_ISSUER).asText(""),
                    ltiConfig.path(Constants.CLIENT_ID).asText(""),
                    ltiConfig.path(Constants.DEPLOYMENT_ID).asText(""));
        }
    }
}
