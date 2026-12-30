package com.forwardmeasure.dataprocessing.api;

/**
 * The declarative step types and their named inputs, as a service that writes an FDP pipeline names
 * them. They are the steps' own: fdp-it's DeclarativeStepsTest checks each against its binding.
 */
public final class StepTypes {
  public static final String READ_WITH_LAYOUT = "ReadWithLayout";
  public static final String CONFORM_TO_LAYOUT = "ConformToLayout";
  public static final String ENTITY_MAPPING = "EntityMapping";
  public static final String SCREENING_DOCUMENTS = "ScreeningDocuments";
  public static final String REFUSED_RECORDS = "RefusedRecords";
  public static final String WRITE_WITH_CONSTRAINTS = "WriteWithConstraints";

  /** The input a ScreeningDocuments step reads its entities by. */
  public static final String SCREENING_DOCUMENTS_INPUT = "entities";

  private StepTypes() {}
}
