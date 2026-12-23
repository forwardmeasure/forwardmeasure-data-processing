package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthenticationRequiredException;
import com.forwardmeasure.authzen.KeycloakOrganizationClaims;
import io.micronaut.context.annotation.Value;
import io.micronaut.security.utils.SecurityService;
import jakarta.inject.Singleton;

/**
 * Reads active-Organization claims strictly from Micronaut Security's verified JWT (never from
 * request body {@code tenant_id}). Mirrors {@code MicronautActiveOrganizationProvider} from
 * platform/FDS.
 */
@Singleton
public class MicronautActiveOrganizationProvider implements ActiveOrganizationProvider {
  private final SecurityService security;
  private final String clientId;

  public MicronautActiveOrganizationProvider(
      SecurityService security,
      @Value("${fdp.authorization.organization-client-id}") String organizationClientId) {
    this.security = security;
    this.clientId = organizationClientId;
  }

  @Override
  public ActiveOrganization current() {
    var authentication =
        security
            .getAuthentication()
            .orElseThrow(
                () -> new AuthenticationRequiredException("An authenticated JWT is required"));
    return KeycloakOrganizationClaims.extract(authentication.getAttributes(), clientId);
  }
}
