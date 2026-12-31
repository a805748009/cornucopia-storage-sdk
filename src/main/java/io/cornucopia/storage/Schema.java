package io.cornucopia.storage;

import java.util.*;
import java.util.stream.IntStream;

/** Fields in a group are compressed together. An optional ascending index is local to each key. */
public record Schema(List<Field> fields, int orderColumn, int pageRows) {
    public enum Type { BOOLEAN, INT16, INT32, INT64, FLOAT64, TIMESTAMP_NS, UTF8, DECIMAL128 }
    public record Field(String name, Type type, boolean nullable, int group, int precision, int scale) {
        public Field(String name, Type type, boolean nullable, int group) {
            this(name, type, nullable, group, 0, 0);
        }
        public Field {
            Objects.requireNonNull(type);
            if (name.isEmpty() || group < 0 || group > 255) throw new IllegalArgumentException(name);
            if (type == Type.DECIMAL128 ? precision < 1 || precision > 38 || scale < 0 || scale > precision
                    : precision != 0 || scale != 0) throw new IllegalArgumentException("decimal parameters");
        }
    }

    public Schema {
        fields = List.copyOf(fields);
        if (fields.isEmpty() || fields.size() > 512 || fields.stream().map(Field::name).distinct().count() != fields.size()
                || orderColumn < -1 || orderColumn >= fields.size() || pageRows < 1 || pageRows > 65536)
            throw new IllegalArgumentException("schema");
        if (orderColumn >= 0) {
            switch (fields.get(orderColumn).type()) {
                case INT16, INT32, INT64, TIMESTAMP_NS -> {}
                default -> throw new IllegalArgumentException("order column must be integral");
            }
        }
        if (fields.stream().mapToInt(Field::group).max().orElseThrow()+1 != fields.stream().map(Field::group).distinct().count())
            throw new IllegalArgumentException("use consecutive groups from zero");
    }

    public int column(String name) {
        for (int c = 0; c < fields.size(); c++) if (fields.get(c).name().equals(name)) return c;
        throw new IllegalArgumentException("unknown field: " + name);
    }

    int[][] groups() {
        int[][] result = new int[fields.stream().mapToInt(Field::group).max().orElseThrow()+1][];
        for (int i = 0; i < result.length; i++) {
            int g = i;
            result[i] = IntStream.range(0, fields.size()).filter(c -> fields.get(c).group() == g).toArray();
        }
        return result;
    }
}
