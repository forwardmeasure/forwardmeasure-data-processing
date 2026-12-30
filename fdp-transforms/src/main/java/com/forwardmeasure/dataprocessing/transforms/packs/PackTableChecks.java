package com.forwardmeasure.dataprocessing.transforms.packs;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.transforms.packs.model.IdentifierLabel;
import com.forwardmeasure.dataprocessing.transforms.packs.model.IdentifierRule;

/** The rules of the packs' tables a JSON Schema cannot state, which their records check. */
public final class PackTableChecks {

  private PackTableChecks() {}

  /** A label's rule is one rule, or one rule for a person's record and one for an entity's. */
  public static void identifierLabel(
      String scheme,
      String issuer,
      String issuerFrom,
      IdentifierRule person,
      IdentifierRule entity) {
    boolean one = scheme != null;
    boolean split = person != null && entity != null;
    if (one == split
        || (!one && (issuer != null || issuerFrom != null))
        || (!split && (person != null || entity != null))) {
      throw new IllegalArgumentException(
          "A label has either "
              + ContractJson.name(IdentifierLabel::scheme)
              + " or both "
              + ContractJson.name(IdentifierLabel::person)
              + " and "
              + ContractJson.name(IdentifierLabel::entity));
    }
  }
}
