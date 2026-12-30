package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.connectors.files.layout.ReadWithLayoutBinding;
import com.forwardmeasure.dataprocessing.connectors.sinks.WriteWithConstraintsBinding;
import com.forwardmeasure.dataprocessing.planner.StepCatalogue;
import com.forwardmeasure.dataprocessing.transforms.ConformToLayout;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMapping;
import com.forwardmeasure.dataprocessing.transforms.screening.ScreeningDocuments;
import java.util.List;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.SqlBindings;
import org.junit.jupiter.api.Test;

/** The launchers' by-name step descriptors are the steps' own. */
class DeclarativeStepsTest {

  @Test
  void theLaunchersKnowEveryDeclarativeStepAsItIs() {
    assertEquals(
        List.of(
            ReadWithLayoutBinding.DESCRIPTOR,
            SqlBindings.DESCRIPTOR,
            ConformToLayout.DESCRIPTOR,
            EntityMapping.DESCRIPTOR,
            ScreeningDocuments.DESCRIPTOR,
            com.forwardmeasure.dataprocessing.transforms.RefusedRecords.DESCRIPTOR,
            WriteWithConstraintsBinding.DESCRIPTOR),
        StepCatalogue.DESCRIPTORS);
  }

  @Test
  void theLaunchersKnowTheRefusedRecordsFieldsAsTheStepMakesThem() {
    var input =
        new org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract(
            org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter.fromBeamSchema(
                com.forwardmeasure.dataprocessing.transforms.Refusals.SCHEMA),
            org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness.BOUNDED,
            org.apache.beam.sdk.extensions.yaml.frontend.planning.WindowContract.GLOBAL);
    var context =
        new org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference.Context(
            "refused",
            com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode(),
            java.util.Map.of("Entities", input),
            org.apache.beam.sdk.extensions.yaml.frontend.planning.WindowContract.GLOBAL,
            null);
    assertEquals(
        com.forwardmeasure.dataprocessing.transforms.RefusedRecords.inference()
            .infer(context)
            .get("main")
            .schema(),
        StepCatalogue.REFUSED_RECORDS_BY_NAME.infer(context).get("main").schema());
  }

  @Test
  void theStepNamesAServiceWritesAreTheStepsOwn() {
    assertEquals(ReadWithLayoutBinding.DESCRIPTOR.yamlType(), StepTypes.READ_WITH_LAYOUT);
    assertEquals(ConformToLayout.DESCRIPTOR.yamlType(), StepTypes.CONFORM_TO_LAYOUT);
    assertEquals(EntityMapping.DESCRIPTOR.yamlType(), StepTypes.ENTITY_MAPPING);
    assertEquals(ScreeningDocuments.DESCRIPTOR.yamlType(), StepTypes.SCREENING_DOCUMENTS);
    assertEquals(ScreeningDocuments.INPUT, StepTypes.SCREENING_DOCUMENTS_INPUT);
    assertEquals(
        WriteWithConstraintsBinding.DESCRIPTOR.yamlType(), StepTypes.WRITE_WITH_CONSTRAINTS);
  }
}
