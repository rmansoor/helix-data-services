package com.crosswalkdata.helix.dataservices.catalog;

/** A refused publish or catalog change, with a stable error code such as {@code HDS-NAME} or {@code HDS-DUPLICATE}. */
public class PublishException extends RuntimeException {
  private final String code;

  public PublishException(String code, String message) {
    super(code + ": " + message);
    this.code = code;
  }

  public String code() {
    return code;
  }
}
