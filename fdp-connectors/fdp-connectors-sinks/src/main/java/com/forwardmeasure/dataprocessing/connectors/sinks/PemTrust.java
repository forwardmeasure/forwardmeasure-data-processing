package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Collection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * A TLS context trusting exactly the certificates of a PEM bundle: a sink's private CA, given as a
 * {@code ca_certificate} secret and resolved on the worker. Shared by every sink kind that talks
 * HTTPS (OpenSearch, Itineris).
 */
public final class PemTrust {

  private PemTrust() {}

  /**
   * An {@link SSLContext} whose trust store holds every certificate of {@code pem}.
   *
   * @param pem one or more PEM certificates
   * @param service the service the CA is for, for messages
   * @throws IllegalArgumentException when the PEM holds no certificate or cannot be read
   */
  public static SSLContext sslContext(String pem, String service) {
    try {
      Collection<? extends Certificate> certs =
          CertificateFactory.getInstance("X.509")
              .generateCertificates(
                  new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII)));
      if (certs.isEmpty()) {
        throw new IllegalArgumentException(
            "The " + service + " ca_certificate PEM contains no certificates");
      }
      KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
      store.load(null, null);
      int idx = 0;
      for (Certificate cert : certs) {
        store.setCertificateEntry("ca-" + idx++, cert);
      }
      TrustManagerFactory tmf =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      tmf.init(store);
      SSLContext ctx = SSLContext.getInstance("TLS");
      ctx.init(null, tmf.getTrustManagers(), null);
      return ctx;
    } catch (GeneralSecurityException | IOException ex) {
      throw new IllegalArgumentException("Invalid " + service + " CA PEM certificate", ex);
    }
  }
}
