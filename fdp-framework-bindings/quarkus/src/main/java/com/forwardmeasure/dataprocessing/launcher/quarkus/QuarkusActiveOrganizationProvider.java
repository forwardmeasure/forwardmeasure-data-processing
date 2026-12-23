package com.forwardmeasure.dataprocessing.launcher.quarkus;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthenticationRequiredException;
import com.forwardmeasure.authzen.KeycloakOrganizationClaims;
import jakarta.enterprise.context.RequestScoped;
import java.io.IOException;
import java.util.Base64;
import java.util.Map;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.jwt.JsonWebToken;

/**
 * Reads active-Organization claims strictly from Quarkus's verified JWT (never from request body
 * {@code tenant_id}). Mirrors {@code QuarkusActiveOrganizationProvider} from platform/FDS.
 */
@RequestScoped
public class QuarkusActiveOrganizationProvider implements ActiveOrganizationProvider {
  private final JsonWebToken token;
  private final ObjectMapper mapper;
  private final String clientId;

  public QuarkusActiveOrganizationProvider(
      JsonWebToken token,
      ObjectMapper mapper,
      @ConfigProperty(name = "fdp.authorization.organization-client-id")
          String organizationClientId) {
    this.token = token;
    this.mapper = mapper;
    this.clientId = organizationClientId;
  }

  @Override
  public ActiveOrganization current() {
    String rawToken = token.getRawToken();
    if (rawToken == null || rawToken.isBlank()) {
      throw new AuthenticationRequiredException("An authenticated JWT is required");
    }
    try {
      String[] segments = rawToken.split("\\.");
      if (segments.length != 3) {
        throw new AuthenticationRequiredException(
            "Verified JWT has an invalid compact representation");
      }
      byte[] payload = Base64.getUrlDecoder().decode(segments[1]);
      Map<String, Object> claims = mapper.readValue(payload, new TypeReference<>() {});
      return KeycloakOrganizationClaims.extract(claims, clientId);
    } catch (IllegalArgumentException | IOException ex) {
      throw new AuthenticationRequiredException("Verified JWT claims could not be decoded", ex);
    }
  }
}
