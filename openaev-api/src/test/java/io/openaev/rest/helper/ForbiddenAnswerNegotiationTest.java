package io.openaev.rest.helper;

import static io.openaev.config.TxCtxArgumentResolver.TENANT_IDS_HEADER;
import static io.openaev.utils.JsonTestUtils.asJsonString;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.openaev.IntegrationTest;
import io.openaev.database.model.Capability;
import io.openaev.database.model.Tenant;
import io.openaev.rest.exception.TenantScopeForbiddenException;
import io.openaev.rest.mapper.MapperApi;
import io.openaev.utils.CsvType;
import io.openaev.utils.TenantIsolationTestHelper;
import io.openaev.utils.mockUser.WithMockUser;
import io.openaev.utils.pagination.SearchPaginationInput;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.servlet.mvc.method.annotation.ExceptionHandlerExceptionResolver;

/**
 * A refusal of the endpoint export answers in the format the client accepts: JSON when the client
 * accepts it, and otherwise the plain text of the scope rule or an empty body, with a handler that
 * answers whatever the {@code Accept} header.
 */
@TestInstance(PER_CLASS)
@Transactional
@WithMockUser
@DisplayName("Answer of a refused endpoint export by accepted media type")
class ForbiddenAnswerNegotiationTest extends IntegrationTest {

  private static final String TEXT_CSV = "text/csv";
  private static final String CLASS_NAME = "io.openaev.rest.helper.ForbiddenAnswerNegotiationTest";
  private static final String MIXED_ACCEPT =
      TEXT_CSV + ", " + MediaType.APPLICATION_JSON_VALUE + ";q=0.9";
  private static final String JSON_REFUSED = MediaType.APPLICATION_JSON_VALUE + ";q=0";
  private static final String PROFILED_JSON = MediaType.APPLICATION_JSON_VALUE + ";profile=v1";
  private static final String UTF8_JSON = MediaType.APPLICATION_JSON_VALUE + ";Charset=UTF-8";
  private static final String ALL_ACCEPTED = MediaType.ALL_VALUE + ";q=1";
  private static final String JSON_WEIGHTED = MediaType.APPLICATION_JSON_VALUE + ";q=0.8";
  private static final String JSON_SUFFIX_RANGE = "application/*+json";

  @Autowired private MockMvc mvc;
  @Autowired private TenantIsolationTestHelper tenantHelper;

  private final Logger resolverLog =
      (Logger) LoggerFactory.getLogger(ExceptionHandlerExceptionResolver.class);
  private final ListAppender<ILoggingEvent> resolverEvents = new ListAppender<>();
  private Level configuredLevel;

  @BeforeEach
  void captureResolverLog() {
    configuredLevel = resolverLog.getLevel();
    resolverLog.setLevel(Level.WARN);
    resolverEvents.list.clear();
    resolverEvents.start();
    resolverLog.addAppender(resolverEvents);
  }

  @AfterEach
  void releaseResolverLog() {
    resolverLog.detachAppender(resolverEvents);
    resolverLog.setLevel(configuredLevel);
  }

  // Each element is the list of the Accept header fields of one request.
  static Stream<List<String>> acceptFieldsAllowingJson() {
    return Stream.of(
        List.of(),
        List.of(MediaType.APPLICATION_JSON_VALUE),
        List.of(MediaType.ALL_VALUE),
        List.of(MIXED_ACCEPT),
        List.of(TEXT_CSV, MediaType.APPLICATION_JSON_VALUE),
        List.of("not a media type"),
        List.of(PROFILED_JSON + ";q=0, " + ALL_ACCEPTED),
        List.of("application/*;profile=v1;q=0, " + ALL_ACCEPTED),
        List.of(UTF8_JSON),
        List.of(JSON_REFUSED, JSON_WEIGHTED),
        List.of(JSON_WEIGHTED, JSON_REFUSED),
        List.of(UTF8_JSON + ";q=0, " + MediaType.APPLICATION_JSON_VALUE),
        List.of(JSON_SUFFIX_RANGE + ";q=0, " + ALL_ACCEPTED),
        List.of("application/*"),
        List.of(MediaType.ALL_VALUE + ";q=0, " + MediaType.APPLICATION_JSON_VALUE),
        List.of(TEXT_CSV + ", " + MediaType.APPLICATION_JSON_VALUE + ";q=high"),
        List.of(""));
  }

  static Stream<List<String>> acceptFieldsRefusingJson() {
    return Stream.of(
        List.of(MediaType.TEXT_PLAIN_VALUE),
        List.of(TEXT_CSV),
        List.of(TEXT_CSV + ", " + JSON_REFUSED),
        List.of(JSON_REFUSED + ", " + ALL_ACCEPTED),
        List.of(ALL_ACCEPTED + ", " + JSON_REFUSED),
        List.of(JSON_REFUSED),
        List.of(TEXT_CSV + ", " + PROFILED_JSON + ";q=1"),
        List.of(PROFILED_JSON + ";q=1, " + TEXT_CSV),
        List.of(UTF8_JSON + ";q=0, " + ALL_ACCEPTED),
        List.of(JSON_SUFFIX_RANGE));
  }

  static Stream<Arguments> scopeRefusalAnswers() {
    return Stream.concat(
        acceptFieldsAllowingJson()
            .map(fields -> Arguments.of(fields, MediaType.APPLICATION_JSON_VALUE)),
        acceptFieldsRefusingJson().map(fields -> Arguments.of(fields, MediaType.TEXT_PLAIN_VALUE)));
  }

  @Nested
  @DisplayName("Right held in some tenants of the scope only")
  class PartialRefusal {

    @ParameterizedTest(name = "accepting {0}")
    @MethodSource(CLASS_NAME + "#scopeRefusalAnswers")
    @DisplayName("given an accepted media type, should answer the scope rule in that format")
    void given_acceptedMediaType_should_answerScopeRuleInThatFormat(
        List<String> accepted, String expectedType) throws Exception {
      // Arrange
      tenantHelper.grantCapabilitiesInTenant(
          Tenant.DEFAULT_TENANT_UUID, Set.of(Capability.ACCESS_ASSETS));
      String otherTenantId =
          tenantHelper.createTenantWithCurrentUser("export-negotiation-b").getId();
      testUserHolder.refreshSecurityContext();

      // Act
      MockHttpServletResponse response =
          exportEndpoints(Tenant.DEFAULT_TENANT_UUID + "," + otherTenantId, accepted);

      // Assert
      assertThat(response.getStatus()).as("status of the endpoint export").isEqualTo(403);
      assertThat(response.getContentType())
          .as("media type of the refusal")
          .startsWith(expectedType);
      assertThat(response.getContentAsString())
          .as("the refusal names the scope rule")
          .contains(TenantScopeForbiddenException.MESSAGE);
      assertThat(resolverEvents.list).as("failures of the exception handlers").isEmpty();
    }
  }

  @Nested
  @DisplayName("Right held in no tenant of the scope")
  class TotalRefusal {

    @ParameterizedTest(name = "accepting {0}")
    @MethodSource(CLASS_NAME + "#acceptFieldsRefusingJson")
    @DisplayName("given a client that does not accept JSON, should answer without a body")
    void given_clientNotAcceptingJson_should_answerWithoutBody(List<String> accepted)
        throws Exception {
      // Arrange
      tenantHelper.attachCurrentUserToTenant(Tenant.DEFAULT_TENANT_UUID);
      testUserHolder.refreshSecurityContext();

      // Act
      MockHttpServletResponse response = exportEndpoints(Tenant.DEFAULT_TENANT_UUID, accepted);

      // Assert
      assertThat(response.getStatus()).as("status of the endpoint export").isEqualTo(403);
      assertThat(response.getContentAsString()).as("body of the refusal").isEmpty();
      assertThat(resolverEvents.list).as("failures of the exception handlers").isEmpty();
    }

    @ParameterizedTest(name = "accepting {0}")
    @MethodSource(CLASS_NAME + "#acceptFieldsAllowingJson")
    @DisplayName("given a client that accepts JSON, should answer in JSON")
    void given_clientAcceptingJson_should_answerInJson(List<String> accepted) throws Exception {
      // Arrange
      tenantHelper.attachCurrentUserToTenant(Tenant.DEFAULT_TENANT_UUID);
      testUserHolder.refreshSecurityContext();

      // Act
      MockHttpServletResponse response = exportEndpoints(Tenant.DEFAULT_TENANT_UUID, accepted);

      // Assert
      assertThat(response.getStatus()).as("status of the endpoint export").isEqualTo(403);
      assertThat(response.getContentType())
          .as("media type of the refusal")
          .startsWith(MediaType.APPLICATION_JSON_VALUE);
      assertThatJson(response.getContentAsString()).node("message").isString().isNotEmpty();
      assertThat(resolverEvents.list).as("failures of the exception handlers").isEmpty();
    }
  }

  // -- HELPERS --

  private MockHttpServletResponse exportEndpoints(String tenantIds, List<String> acceptFields)
      throws Exception {
    MockHttpServletRequestBuilder request =
        MockMvcRequestBuilders.post(MapperApi.MAPPER_URI + MapperApi.EXPORT_URI + "/csv")
            .header(TENANT_IDS_HEADER, tenantIds)
            .param("csvType", CsvType.ENDPOINTS.name())
            .contentType(MediaType.APPLICATION_JSON)
            .content(asJsonString(new SearchPaginationInput()))
            .with(csrf());
    acceptFields.forEach(field -> request.header(HttpHeaders.ACCEPT, field));
    return mvc.perform(request).andReturn().getResponse();
  }
}
