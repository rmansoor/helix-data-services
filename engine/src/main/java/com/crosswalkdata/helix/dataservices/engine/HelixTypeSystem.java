package com.crosswalkdata.helix.dataservices.engine;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Type rules that match what DuckDB computes, so the types reported at prepare time are the types delivered
 * (CWDI-489 design change 2; results are also cast to these types).
 */
public final class HelixTypeSystem extends RelDataTypeSystemImpl {
  public static final HelixTypeSystem INSTANCE = new HelixTypeSystem();

  private HelixTypeSystem() {}

  @Override
  public int getMaxPrecision(SqlTypeName t) {
    return switch (t) {
      case DECIMAL -> 38;
      case TIMESTAMP, TIMESTAMP_WITH_LOCAL_TIME_ZONE, TIME -> 9;
      default -> super.getMaxPrecision(t);
    };
  }

  @Override
  public int getMaxScale(SqlTypeName t) {
    return t == SqlTypeName.DECIMAL ? 38 : super.getMaxScale(t);
  }

  /** AVG over integers is DOUBLE, as DuckDB computes it, not a truncated integer. */
  @Override
  public RelDataType deriveAvgAggType(RelDataTypeFactory tf, RelDataType argType) {
    if (SqlTypeName.INT_TYPES.contains(argType.getSqlTypeName())) {
      return tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.DOUBLE), argType.isNullable());
    }
    return super.deriveAvgAggType(tf, argType);
  }

  /** CASE and UNION branches of different string lengths give VARCHAR, not space-padded CHAR. */
  @Override
  public boolean shouldConvertRaggedUnionTypesToVarying() {
    return true;
  }
}
