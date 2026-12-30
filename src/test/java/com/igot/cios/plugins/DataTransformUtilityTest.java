package com.igot.cios.plugins;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.igot.cios.dto.LogStatus;
import com.igot.cios.entity.CornellContentEntity;
import com.igot.cios.entity.FileInfoEntity;
import com.igot.cios.exception.CiosContentException;
import com.igot.cios.repository.CornellContentRepository;
import com.igot.cios.repository.FileInfoRepository;
import com.igot.cios.util.CbServerProperties;
import com.igot.cios.util.Constants;
import com.igot.cios.util.elasticsearch.service.EsUtilService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.*;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.RestTemplate;

import java.sql.Timestamp;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DataTransformUtilityTest {

    @InjectMocks
    private DataTransformUtility dataTransformUtility;

    private ObjectMapper objectMapper;

    @Mock
    private CbServerProperties cbServerProperties;

    @Mock
    private RestTemplate restTemplate;

    @Mock
    private FileInfoRepository fileInfoRepository;

    @Mock
    private EsUtilService esUtilService;

    @Mock
    private CornellContentRepository cornellContentRepository;

    @Mock
    private LogStatus logStatus;


    @BeforeEach
    void setup() {
        objectMapper = new ObjectMapper();
        MockitoAnnotations.openMocks(this);
        ReflectionTestUtils.setField(dataTransformUtility, "objectMapper", objectMapper);
    }

    // ---------------- getAdminAccessToken ----------------
    @Test
    void getAdminAccessToken_success() {
        cbServerProperties.keycloakUrl = "http://keycloak";
        cbServerProperties.ssoUsername = "admin";
        cbServerProperties.ssoPassword = "password";

        Map<String, Object> tokenResponse = new HashMap<>();
        tokenResponse.put("access_token", "test-token");

        ResponseEntity<Map<String, Object>> response =
                new ResponseEntity<>(tokenResponse, HttpStatus.OK);

        doReturn(response)
                .when(restTemplate)
                .exchange(
                        anyString(),
                        eq(HttpMethod.POST),
                        any(HttpEntity.class),
                        ArgumentMatchers.<ParameterizedTypeReference<Map<String, Object>>>any()
                );

        String token = dataTransformUtility.getAdminAccessToken();

        assertEquals("test-token", token);
    }


    @Test
    void getAdminAccessToken_failure() {
        when(restTemplate.exchange(
                anyString(),
                eq(HttpMethod.POST),
                any(HttpEntity.class),
                ArgumentMatchers.<ParameterizedTypeReference<Map<String, Object>>>any()
        )).thenThrow(new RuntimeException("KC down"));

        assertThrows(
                CiosContentException.class,
                () -> dataTransformUtility.getAdminAccessToken()
        );
    }

    @Test
    void createFileInfo_success() {
        Timestamp now = new Timestamp(System.currentTimeMillis());

        when(fileInfoRepository.save(any(FileInfoEntity.class)))
                .thenAnswer(inv -> inv.getArgument(0));

        String fileId = dataTransformUtility.createFileInfo(
                "partner1",
                null,
                "file.csv",
                now,
                now,
                "SUCCESS",
                "gcp.csv",
                "content.csv"
        );

        assertNotNull(fileId);
        verify(fileInfoRepository).save(any(FileInfoEntity.class));
    }

    @Test
    void updateDateFormatFromTimestampForCoursera_success() {
        long timestamp = 1700000000000L;

        String result =
                dataTransformUtility.updateDateFormatFromTimestampForCoursera(timestamp);

        assertNotNull(result);
        assertTrue(result.contains("-"));
    }

    @Test
    void getExistingMappers_success() throws Exception {
        cbServerProperties.keycloakUrl = "http://keycloak";
        ObjectMapper mapper = new ObjectMapper();
        JsonNode responseNode = mapper.readTree("""
            [
              {"name": "username", "id": "id-1"},
              {"name": "email", "id": "id-2"}
            ]
            """);

        ResponseEntity<JsonNode> response =
                new ResponseEntity<>(responseNode, HttpStatus.OK);
        doReturn(response)
                .when(restTemplate)
                .exchange(
                        anyString(),
                        eq(HttpMethod.GET),
                        any(HttpEntity.class),
                        eq(JsonNode.class)
                );

        Map<String, String> result =
                dataTransformUtility.getExistingMappers("token", "client-id");

        assertEquals(2, result.size());
        assertEquals("id-1", result.get("username"));
        assertEquals("id-2", result.get("email"));
    }

    @Test
    void updateProtocolMapper_success() {
        cbServerProperties.keycloakUrl = "http://keycloak";

        Map<String, Object> mapperPayload = new HashMap<>();
        mapperPayload.put("id", "mapper-id");
        mapperPayload.put("name", "firstname");

        doReturn(ResponseEntity.noContent().build())
                .when(restTemplate)
                .exchange(
                        anyString(),
                        eq(HttpMethod.PUT),
                        any(HttpEntity.class),
                        eq(Void.class)
                );
        assertDoesNotThrow(() ->
                dataTransformUtility.updateProtocolMapper(
                        "token",
                        "client-id",
                        mapperPayload
                )
        );
    }

    @Test
    void createProtocolMapper_success() {
        cbServerProperties.keycloakUrl = "http://keycloak";

        Map<String, Object> mapperPayload = new HashMap<>();
        mapperPayload.put("name", "email-mapper");
        mapperPayload.put("protocol", "saml");
        mapperPayload.put("protocolMapper", "saml-user-property-mapper");

        doReturn(new ResponseEntity<>("mapper-id", HttpStatus.CREATED))
                .when(restTemplate)
                .postForEntity(
                        anyString(),
                        any(HttpEntity.class),
                        eq(String.class)
                );

        assertDoesNotThrow(() ->
                dataTransformUtility.createProtocolMapper(
                        "token",
                        "client-id",
                        mapperPayload
                )
        );
        verify(restTemplate, times(1)).postForEntity(
                anyString(),
                any(HttpEntity.class),
                eq(String.class)
        );
    }

    @Test
    void createProtocolMapper_failure_httpError() {
        cbServerProperties.keycloakUrl = "http://keycloak";

        Map<String, Object> mapperPayload = new HashMap<>();
        mapperPayload.put("name", "email-mapper");

        doThrow(new org.springframework.web.client.HttpClientErrorException(
                HttpStatus.NOT_FOUND,
                "404 Not Found: {\"error\":\"Could not find client\"}"
        )).when(restTemplate)
                .postForEntity(
                        anyString(),
                        any(HttpEntity.class),
                        eq(String.class)
                );

        assertThrows(
                CiosContentException.class,
                () -> dataTransformUtility.createProtocolMapper(
                        "token",
                        "invalid-client-id",
                        mapperPayload
                )
        );
    }

    @Test
    void createProtocolMapper_failure_generalException() {
        cbServerProperties.keycloakUrl = "http://keycloak";

        Map<String, Object> mapperPayload = new HashMap<>();
        mapperPayload.put("name", "email-mapper");

        doThrow(new RuntimeException("Connection timeout"))
                .when(restTemplate)
                .postForEntity(
                        anyString(),
                        any(HttpEntity.class),
                        eq(String.class)
                );

        assertThrows(
                CiosContentException.class,
                () -> dataTransformUtility.createProtocolMapper(
                        "token",
                        "client-id",
                        mapperPayload
                )
        );
    }

    @Test
    void dataBulkSave_success_withMultipleEntities() {
        String partnerCode = "TEST_PARTNER";
        String partnerId = "partner-123";
        List<CornellContentEntity> entityList = new ArrayList<>();

        CornellContentEntity entity1 = createMockContentEntity("ext-001", partnerId, partnerCode);
        CornellContentEntity entity2 = createMockContentEntity("ext-002", partnerId, partnerCode);
        entityList.add(entity1);
        entityList.add(entity2);

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(2L);
        when(esUtilService.addDocument(anyString(), anyString(), anyMap(), anyString())).thenReturn("doc-id");
        when(cbServerProperties.getElasticCiosContentJsonPath()).thenReturn("/path/to/mapping.json");

        JsonNode partnerResponse = createMockPartnerInfoResponse(partnerId);
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        
        ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode);

       
        verify(cornellContentRepository, times(1)).saveAll(entityList);
        verify(esUtilService, times(2)).addDocument(
            eq(Constants.CIOS_CONTENT_INDEX_NAME),
            anyString(),
            anyMap(),
            anyString()
        );
        verify(cornellContentRepository, times(1)).countByPartnerCode(partnerCode);
        verify(restTemplate, times(1)).postForEntity(anyString(), any(HttpEntity.class), eq(String.class));
    }

    @Test
    void dataBulkSave_success_withSingleEntity() {
        String partnerCode = "TEST_PARTNER";
        String partnerId = "partner-123";
        List<CornellContentEntity> entityList = new ArrayList<>();

        CornellContentEntity entity = createMockContentEntity("ext-001", partnerId, partnerCode);
        entityList.add(entity);

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(1L);
        when(esUtilService.addDocument(anyString(), anyString(), anyMap(), anyString())).thenReturn("doc-id");
        when(cbServerProperties.getElasticCiosContentJsonPath()).thenReturn("/path/to/mapping.json");

        JsonNode partnerResponse = createMockPartnerInfoResponse(partnerId);
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        
        ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode);

       
        verify(cornellContentRepository, times(1)).saveAll(entityList);
        verify(esUtilService, times(1)).addDocument(
            eq(Constants.CIOS_CONTENT_INDEX_NAME),
            eq(partnerCode + "_ext-001"),
            anyMap(),
            anyString()
        );
        verify(cornellContentRepository, times(1)).countByPartnerCode(partnerCode);
    }

    @Test
    void dataBulkSave_success_withEmptyList() {
        String partnerCode = "TEST_PARTNER";
        List<CornellContentEntity> entityList = new ArrayList<>();

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(0L);

        JsonNode partnerResponse = createMockPartnerInfoResponse("partner-123");
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        
        ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode);

       
        verify(cornellContentRepository, times(1)).saveAll(entityList);
        verify(esUtilService, never()).addDocument(anyString(), anyString(), anyMap(), anyString());
        verify(cornellContentRepository, times(1)).countByPartnerCode(partnerCode);
    }

    @Test
    void dataBulkSave_handlesElasticsearchException() {
        
        String partnerCode = "TEST_PARTNER";
        String partnerId = "partner-123";
        List<CornellContentEntity> entityList = new ArrayList<>();

        CornellContentEntity entity1 = createMockContentEntity("ext-001", partnerId, partnerCode);
        CornellContentEntity entity2 = createMockContentEntity("ext-002", partnerId, partnerCode);
        entityList.add(entity1);
        entityList.add(entity2);

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(2L);
        when(cbServerProperties.getElasticCiosContentJsonPath()).thenReturn("/path/to/mapping.json");

        // First call succeeds, second call fails
        when(esUtilService.addDocument(anyString(), anyString(), anyMap(), anyString()))
            .thenReturn("doc-id")
            .thenThrow(new RuntimeException("ES connection error"));

        JsonNode partnerResponse = createMockPartnerInfoResponse(partnerId);
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        assertDoesNotThrow(() ->
            ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode)
        );

       
        verify(cornellContentRepository, times(1)).saveAll(entityList);
        verify(esUtilService, times(2)).addDocument(anyString(), anyString(), anyMap(), anyString());
        verify(cornellContentRepository, times(1)).countByPartnerCode(partnerCode);
    }

    @Test
    void dataBulkSave_verifyUniqueIdFormat() {
        
        String partnerCode = "TEST_PARTNER";
        String partnerId = "partner-123";
        String externalId = "ext-001";
        List<CornellContentEntity> entityList = new ArrayList<>();

        CornellContentEntity entity = createMockContentEntity(externalId, partnerId, partnerCode);
        entityList.add(entity);

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(1L);
        when(esUtilService.addDocument(anyString(), anyString(), anyMap(), anyString())).thenReturn("doc-id");
        when(cbServerProperties.getElasticCiosContentJsonPath()).thenReturn("/path/to/mapping.json");

        JsonNode partnerResponse = createMockPartnerInfoResponse(partnerId);
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        
        ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode);


        String expectedUniqueId = partnerCode + "_" + externalId;
        verify(esUtilService, times(1)).addDocument(
            eq(Constants.CIOS_CONTENT_INDEX_NAME),
            eq(expectedUniqueId),
            anyMap(),
            anyString()
        );
    }

    @Test
    void dataBulkSave_updatesTotalCourseCount() {
        
        String partnerCode = "TEST_PARTNER";
        String partnerId = "partner-123";
        Long expectedCourseCount = 5L;
        List<CornellContentEntity> entityList = new ArrayList<>();

        CornellContentEntity entity = createMockContentEntity("ext-001", partnerId, partnerCode);
        entityList.add(entity);

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(expectedCourseCount);
        when(esUtilService.addDocument(anyString(), anyString(), anyMap(), anyString())).thenReturn("doc-id");
        when(cbServerProperties.getElasticCiosContentJsonPath()).thenReturn("/path/to/mapping.json");

        JsonNode partnerResponse = createMockPartnerInfoResponse(partnerId);
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        
        ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode);

       
        verify(cornellContentRepository, times(1)).countByPartnerCode(partnerCode);

        // Verify postForEntity was called with updated partner data
        verify(restTemplate, times(1)).postForEntity(
            anyString(),
            argThat(httpEntity -> {
                try {
                    JsonNode body = objectMapper.readTree(objectMapper.writeValueAsString(((HttpEntity<?>) httpEntity).getBody()));
                    return body.path(Constants.DATA).get(Constants.TOTAL_COURSES_COUNT).asLong() == expectedCourseCount;
                } catch (Exception e) {
                    return false;
                }
            }),
            eq(String.class)
        );
    }

    @Test
    void dataBulkSave_callsFlattenContentData() {
        
        String partnerCode = "TEST_PARTNER";
        String partnerId = "partner-123";
        List<CornellContentEntity> entityList = new ArrayList<>();

        CornellContentEntity entity = createMockContentEntity("ext-001", partnerId, partnerCode);
        entityList.add(entity);

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(1L);
        when(esUtilService.addDocument(anyString(), anyString(), anyMap(), anyString())).thenReturn("doc-id");
        when(cbServerProperties.getElasticCiosContentJsonPath()).thenReturn("/path/to/mapping.json");

        JsonNode partnerResponse = createMockPartnerInfoResponse(partnerId);
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        
        ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode);

        verify(esUtilService, times(1)).addDocument(
            anyString(),
            anyString(),
            argThat(map -> !map.containsKey(Constants.CIOS_DATA)), // After flattening, CIOS_DATA should be removed
            anyString()
        );
    }

    @Test
    void dataBulkSave_updatesPartnerInfo() {
        
        String partnerCode = "TEST_PARTNER";
        String partnerId = "partner-123";
        List<CornellContentEntity> entityList = new ArrayList<>();

        CornellContentEntity entity = createMockContentEntity("ext-001", partnerId, partnerCode);
        entityList.add(entity);

        when(cornellContentRepository.saveAll(anyList())).thenReturn(entityList);
        when(cornellContentRepository.countByPartnerCode(partnerCode)).thenReturn(1L);
        when(esUtilService.addDocument(anyString(), anyString(), anyMap(), anyString())).thenReturn("doc-id");
        when(cbServerProperties.getElasticCiosContentJsonPath()).thenReturn("/path/to/mapping.json");

        JsonNode partnerResponse = createMockPartnerInfoResponse(partnerId);
        when(restTemplate.exchange(
            anyString(),
            eq(HttpMethod.GET),
            any(HttpEntity.class),
            eq(Map.class)
        )).thenReturn(ResponseEntity.ok(createPartnerApiResponse(partnerResponse)));

        when(restTemplate.postForEntity(anyString(), any(HttpEntity.class), eq(String.class)))
            .thenReturn(ResponseEntity.ok("success"));

        
        ReflectionTestUtils.invokeMethod(dataTransformUtility, "dataBulkSave", entityList, partnerCode);

       
        verify(restTemplate, times(1)).postForEntity(
            anyString(),
            any(HttpEntity.class),
            eq(String.class)
        );
    }

    // ---------------- updateProcessedDataInDb :: courseType defaulting ----------------

    @Test
    void updateProcessedDataInDb_defaultsCourseTypeToPaid_whenFieldMissing() {
        JsonNode transformedContent = buildTransformedContent(content -> {
            // courseType intentionally not set
        });
        JsonNode result = runUpdateProcessedDataInDbAndCaptureTransformedContent(transformedContent);

        assertEquals(Constants.COURSE_TYPE_PAID, result.path(Constants.COURSE_TYPE).asText());
    }

    @Test
    void updateProcessedDataInDb_defaultsCourseTypeToPaid_whenFieldIsNull() {
        JsonNode transformedContent = buildTransformedContent(content -> content.putNull(Constants.COURSE_TYPE));
        JsonNode result = runUpdateProcessedDataInDbAndCaptureTransformedContent(transformedContent);

        assertEquals(Constants.COURSE_TYPE_PAID, result.path(Constants.COURSE_TYPE).asText());
    }

    @Test
    void updateProcessedDataInDb_defaultsCourseTypeToPaid_whenFieldIsBlank() {
        JsonNode transformedContent = buildTransformedContent(content -> content.put(Constants.COURSE_TYPE, "   "));
        JsonNode result = runUpdateProcessedDataInDbAndCaptureTransformedContent(transformedContent);

        assertEquals(Constants.COURSE_TYPE_PAID, result.path(Constants.COURSE_TYPE).asText());
    }

    @Test
    void updateProcessedDataInDb_preservesExistingCourseType_whenAlreadyFree() {
        JsonNode transformedContent = buildTransformedContent(content -> content.put(Constants.COURSE_TYPE, Constants.COURSE_TYPE_FREE));
        JsonNode result = runUpdateProcessedDataInDbAndCaptureTransformedContent(transformedContent);

        assertEquals(Constants.COURSE_TYPE_FREE, result.path(Constants.COURSE_TYPE).asText());
    }

    @Test
    void updateProcessedDataInDb_preservesExistingCourseType_whenAlreadyPaid() {
        JsonNode transformedContent = buildTransformedContent(content -> content.put(Constants.COURSE_TYPE, Constants.COURSE_TYPE_PAID));
        JsonNode result = runUpdateProcessedDataInDbAndCaptureTransformedContent(transformedContent);

        assertEquals(Constants.COURSE_TYPE_PAID, result.path(Constants.COURSE_TYPE).asText());
    }

    private JsonNode buildTransformedContent(java.util.function.Consumer<ObjectNode> contentCustomizer) {
        ObjectNode content = objectMapper.createObjectNode();
        content.put(Constants.NAME, "Test Course");
        contentCustomizer.accept(content);
        ObjectNode root = objectMapper.createObjectNode();
        root.set(Constants.CONTENT, content);
        return root;
    }

    @SuppressWarnings("unchecked")
    private JsonNode runUpdateProcessedDataInDbAndCaptureTransformedContent(JsonNode transformedContent) {
        DataTransformUtility spyUtility = Mockito.spy(dataTransformUtility);
        doReturn(transformedContent).when(spyUtility).transformData(any(), anyList());
        doReturn(new HashMap<String, Object>())
                .when(spyUtility)
                .validatePayloadAndWriteLogsToFile(anyString(), any(JsonNode.class), anyString(), anyString(), anyString(), anyString(), any(Timestamp.class));

        List<Map<String, String>> transformData = new ArrayList<>();
        transformData.add(new HashMap<>());

        spyUtility.updateProcessedDataInDb(transformData, "TEST_PARTNER", "file.csv", "file-id-1", "partner-id-1", new ArrayList<>());

        ArgumentCaptor<JsonNode> captor = ArgumentCaptor.forClass(JsonNode.class);
        verify(spyUtility).validatePayloadAndWriteLogsToFile(
                eq(Constants.DATA_PAYLOAD_VALIDATION_FILE),
                captor.capture(),
                eq("file.csv"),
                eq("TEST_PARTNER"),
                eq("file-id-1"),
                eq("partner-id-1"),
                any(Timestamp.class)
        );

        return captor.getValue().get(0).path(Constants.CONTENT);
    }

    // ---------------- updateProcessedDataInDb: courseType defaulting ----------------

    @Test
    void updateProcessedDataInDb_defaultsCourseTypeToPaid_whenMissing() {
        JsonNode transformed = contentPayload(null);
        JsonNode result = invokeUpdateProcessedDataInDbAndCaptureTransformed(transformed);

        assertEquals(Constants.COURSE_TYPE_PAID, result.get(0).path(Constants.CONTENT).path(Constants.COURSE_TYPE).asText());
    }

    @Test
    void updateProcessedDataInDb_defaultsCourseTypeToPaid_whenBlank() {
        JsonNode transformed = contentPayload("");
        JsonNode result = invokeUpdateProcessedDataInDbAndCaptureTransformed(transformed);

        assertEquals(Constants.COURSE_TYPE_PAID, result.get(0).path(Constants.CONTENT).path(Constants.COURSE_TYPE).asText());
    }

    @Test
    void updateProcessedDataInDb_preservesExistingCourseType_whenPresent() {
        JsonNode transformed = contentPayload("free");
        JsonNode result = invokeUpdateProcessedDataInDbAndCaptureTransformed(transformed);

        assertEquals("free", result.get(0).path(Constants.CONTENT).path(Constants.COURSE_TYPE).asText());
    }

    @Test
    void parseProviderCustomClaimIfPresent_success() {
        ObjectNode contentNode = objectMapper.createObjectNode();

        String providerCustomClaim = """
        {
            "link_type": "COURSE",
            "course_id": "joRZVwp9Eeun_RJEc0KNDw",
            "organization_id": "38fNLqIAQ5C9FXQVtAwAOQ",
            "program_id": "XKGCT3amR96hgk92pufecQ",
            "coursera_source_context_id": null
        }
        """;

        contentNode.put(Constants.PROVIDER_CUSTOM_CLAIM, providerCustomClaim);

        ReflectionTestUtils.invokeMethod(
                dataTransformUtility,
                "parseJsonFieldIfPresent",
                contentNode,
                Constants.PROVIDER_CUSTOM_CLAIM
        );

        JsonNode result = contentNode.get(Constants.PROVIDER_CUSTOM_CLAIM);

        assertNotNull(result);
        assertTrue(result.isObject());
        assertEquals("COURSE", result.path("link_type").asText());
        assertEquals("joRZVwp9Eeun_RJEc0KNDw", result.path("course_id").asText());
        assertEquals("38fNLqIAQ5C9FXQVtAwAOQ", result.path("organization_id").asText());
        assertEquals("XKGCT3amR96hgk92pufecQ", result.path("program_id").asText());
        assertTrue(result.path("coursera_source_context_id").isNull());
    }

    @Test
    void parseProviderCustomClaimIfPresent_whenAlreadyObject() {
        ObjectNode contentNode = objectMapper.createObjectNode();

        ObjectNode providerCustomClaim = objectMapper.createObjectNode();
        providerCustomClaim.put("link_type", "COURSE");
        providerCustomClaim.put("course_id", "course-123");

        contentNode.set(Constants.PROVIDER_CUSTOM_CLAIM, providerCustomClaim);

        ReflectionTestUtils.invokeMethod(
                dataTransformUtility,
                "parseJsonFieldIfPresent",
                contentNode,
                Constants.PROVIDER_CUSTOM_CLAIM
        );

        JsonNode result = contentNode.get(Constants.PROVIDER_CUSTOM_CLAIM);

        assertTrue(result.isObject());
        assertEquals("COURSE", result.path("link_type").asText());
        assertEquals("course-123", result.path("course_id").asText());
    }

    @Test
    void parseProviderCustomClaimIfPresent_invalidJson() {
        ObjectNode contentNode = objectMapper.createObjectNode();

        String invalidJson = "{link_type: COURSE, course_id: course-123}";

        contentNode.put(Constants.PROVIDER_CUSTOM_CLAIM, invalidJson);

        ReflectionTestUtils.invokeMethod(
                dataTransformUtility,
                "parseJsonFieldIfPresent",
                contentNode,
                Constants.PROVIDER_CUSTOM_CLAIM
        );

        JsonNode result = contentNode.get(Constants.PROVIDER_CUSTOM_CLAIM);

        assertNotNull(result);
        assertTrue(result.isTextual());
        assertEquals(invalidJson, result.asText());
    }


    @Test
    void parseProviderCustomClaimIfPresent_whenFieldMissing() {
        ObjectNode contentNode = objectMapper.createObjectNode();

        contentNode.put("name", "Test Course");

        assertDoesNotThrow(() ->
                ReflectionTestUtils.invokeMethod(
                        dataTransformUtility,
                        "parseJsonFieldIfPresent",
                        contentNode,
                        Constants.PROVIDER_CUSTOM_CLAIM
                )
        );

        assertFalse(contentNode.has(Constants.PROVIDER_CUSTOM_CLAIM));
    }

    private ObjectNode contentPayload(String courseType) {
        ObjectNode content = objectMapper.createObjectNode();
        if (courseType != null) {
            content.put(Constants.COURSE_TYPE, courseType);
        }
        ObjectNode eachContentData = objectMapper.createObjectNode();
        eachContentData.set(Constants.CONTENT, content);
        return eachContentData;
    }

    @SuppressWarnings("unchecked")
    private JsonNode invokeUpdateProcessedDataInDbAndCaptureTransformed(JsonNode transformedContentData) {
        DataTransformUtility spyUtility = spy(dataTransformUtility);
        doReturn(transformedContentData).when(spyUtility).transformData(any(), anyList());
        doReturn(new HashMap<>()).when(spyUtility).validatePayloadAndWriteLogsToFile(
                anyString(), any(JsonNode.class), anyString(), anyString(), anyString(), anyString(), any(Timestamp.class));

        spyUtility.updateProcessedDataInDb(
                List.of(Map.of("name", "Test Content")),
                "TEST_PARTNER",
                "file.csv",
                "file-id-1",
                "partner-id-1",
                Collections.emptyList()
        );

        ArgumentCaptor<JsonNode> captor = ArgumentCaptor.forClass(JsonNode.class);
        verify(spyUtility).validatePayloadAndWriteLogsToFile(
                anyString(), captor.capture(), anyString(), anyString(), anyString(), anyString(), any(Timestamp.class));
        return captor.getValue();
    }

    private CornellContentEntity createMockContentEntity(String externalId, String partnerId, String partnerCode) {
        CornellContentEntity entity = new CornellContentEntity();
        entity.setExternalId(externalId);
        entity.setPartnerId(partnerId);
        entity.setPartnerCode(partnerCode);
        entity.setIsActive(false);
        entity.setCreatedDate(new Timestamp(System.currentTimeMillis()));
        entity.setUpdatedDate(new Timestamp(System.currentTimeMillis()));

        ObjectNode ciosData = objectMapper.createObjectNode();
        ObjectNode content = objectMapper.createObjectNode();
        content.put("name", "Test Content " + externalId);
        content.put("status", Constants.NOT_INITIATED);
        ciosData.set(Constants.CONTENT, content);
        entity.setCiosData(ciosData);

        return entity;
    }

    private JsonNode createMockPartnerInfoResponse(String partnerId) {
        ObjectNode response = objectMapper.createObjectNode();
        ObjectNode data = objectMapper.createObjectNode();
        data.put("id", partnerId);
        data.put("partnerName", "Test Partner");
        data.put(Constants.TOTAL_COURSES_COUNT, 0);
        response.set(Constants.DATA, data);
        return response;
    }

    private Map<String, Object> createPartnerApiResponse(JsonNode partnerData) {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESULT, objectMapper.convertValue(partnerData, Map.class));
        return apiResponse;
    }
}
