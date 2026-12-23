package com.forwardmeasure.dataprocessing.launcher.spring;

import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthenticationRequiredException;
import com.forwardmeasure.authzen.KeycloakOrganizationClaims;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

/**
 * Reads active-Organization claims strictly from Spring Security's verified JWT (never from request
 * body {@code tenant_id}). Mirrors {@code SpringActiveOrganizationProvider} from platform/FDS.
 */
public class SpringActiveOrganizationProvider implements ActiveOrganizationProvider {
  private final String clientId;

  public SpringActiveOrganizationProvider(String organizationClientId) {
    this.clientId = organizationClientId;
  }

  @Override
  public ActiveOrganization current() {
    var authentication = SecurityContextHolder.getContext().getAuthentication();
    if (!(authentication instanceof JwtAuthenticationToken token)
        || !authentication.isAuthenticated()) {
      throw new AuthenticationRequiredException("An authenticated JWT is required");
    }
    return KeycloakOrganizationClaims.extract(token.getToken().getClaims(), clientId);
  }
}
