package com.crosswalkdata.helix.dataservices.catalog;

/**
 * One output field of the service step, as the pipeline describes it at publish time.
 *
 * @param name      field name, which becomes the column name
 * @param type      the pipeline value type
 * @param length    string length or number length; null or negative when unknown
 * @param precision number precision (scale); null or negative when unknown
 * @param notNull   true only when the publish-time analysis proves the field is never null
 */
public record PipelineField(String name, PipelineFieldType type, Integer length, Integer precision, boolean notNull) {

  /** Value types of pipeline fields. */
  public enum PipelineFieldType { STRING, INTEGER, NUMBER, BIGNUMBER, DATE, TIMESTAMP, BOOLEAN, BINARY, INTERNET_ADDRESS }

  public static PipelineField of(String name, PipelineFieldType type) {
    return new PipelineField(name, type, null, null, false);
  }

  boolean hasLength() {
    return length != null && length > 0;
  }

  boolean hasPrecision() {
    return precision != null && precision >= 0;
  }
}
