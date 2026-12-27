package com.crosswalkdata.helix.dataservices.engine;

import java.util.Locale;
import java.util.Set;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.util.SqlBasicVisitor;

/**
 * Functions the engine accepts. Calcite validates many standard functions that the executor would compute differently
 * or not at all; anything not listed here is refused at plan time with HDS-SQL-FUNCTION, so a query never fails half
 * way, or silently differs, inside the executor. Operators (+, ||, =, LIKE, IN, BETWEEN, CASE, ...) are always allowed.
 */
public final class FunctionPolicy {
  private FunctionPolicy() {}

  static final Set<String> ALLOWED = Set.of(
      // conversion and conditional
      "CAST", "COALESCE", "NULLIF",
      // strings
      "UPPER", "LOWER", "TRIM", "SUBSTRING", "CHAR_LENGTH", "CHARACTER_LENGTH", "POSITION", "REPLACE",
      // numbers
      "ABS", "CEIL", "CEILING", "FLOOR", "ROUND", "MOD", "POWER", "SQRT", "EXP", "LN", "LOG10", "SIGN",
      // dates
      "EXTRACT", "CURRENT_DATE", "CURRENT_TIMESTAMP",
      // aggregates
      "COUNT", "SUM", "$SUM0", "AVG", "MIN", "MAX", "STDDEV_POP", "STDDEV_SAMP", "VAR_POP", "VAR_SAMP",
      // window functions
      "ROW_NUMBER", "RANK", "DENSE_RANK", "PERCENT_RANK", "CUME_DIST", "NTILE", "LAG", "LEAD", "FIRST_VALUE",
      "LAST_VALUE");

  /** Throws HDS-SQL-FUNCTION for the first function not on the list. */
  public static void check(SqlNode validated, String sql) {
    validated.accept(new SqlBasicVisitor<Void>() {
      @Override
      public Void visit(SqlCall call) {
        if (call.getOperator() instanceof SqlFunction f && !ALLOWED.contains(f.getName().toUpperCase(Locale.ROOT))) {
          var pos = call.getParserPosition();
          throw new EngineException("HDS-SQL-FUNCTION", "the function " + f.getName()
              + " is not supported (at line " + pos.getLineNum() + ", column " + pos.getColumnNum() + ")",
              pos.getLineNum(), pos.getColumnNum(), f.getName(), null);
        }
        return super.visit(call);
      }
    });
  }
}
