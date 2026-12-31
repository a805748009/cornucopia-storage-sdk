package io.cornucopia.storage;

import java.nio.channels.FileChannel;
import java.io.IOException;
import java.util.*;
import static io.cornucopia.storage.Format.*;

/** Joins surviving page edges to a replacement batch. Dictionaries are local to each input page. */
final class PageBatch {
    private record Part(Vector[] columns, int first, int count) {}
    private final List<Part> parts = new ArrayList<>(3);
    private int rows;

    int rows() { return rows; }

    void add(Vector[] columns, int first, int count) {
        if (count == 0) return;
        rows = Math.addExact(rows, count);
        parts.add(new Part(columns, first, count));
    }

    static Vector[] decode(FileChannel file, Schema schema, int[][] groups, Page page) throws IOException {
        Vector[] columns = new Vector[schema.fields().size()];
        for (int g=0; g<groups.length; g++) {
            var decoded = Codec.decode(schema,groups[g],page.count(),inflate(file,page.frames()[g]));
            for (int c : groups[g]) columns[c] = decoded[c];
        }
        return columns;
    }

    Vector[] join(Schema schema) {
        if (rows == 0) return null;
        Part first = parts.getFirst();
        if (parts.size()==1 && rows==first.columns[0].words().length) return first.columns;
        Vector[] result = new Vector[schema.fields().size()];
        for (int c=0; c<result.length; c++) {
            var type = schema.fields().get(c).type();
            long[] words = new long[rows];
            long[] upper = type == Schema.Type.DECIMAL128 ? new long[rows] : null;
            Map<String,Integer> dict = type == Schema.Type.UTF8 ? new LinkedHashMap<>() : null;
            byte[] valid = null;
            int at = 0;
            for (Part part : parts) {
                var v = part.columns[c];
                if (v.valid() != null) {
                    if (valid == null) {
                        valid = new byte[rows];
                        Arrays.fill(valid,(byte)1);
                    }
                    System.arraycopy(v.valid(),part.first,valid,at,part.count);
                }
                if (dict == null) {
                    System.arraycopy(v.words(),part.first,words,at,part.count);
                    if (upper != null) System.arraycopy(v.upper(),part.first,upper,at,part.count);
                } else {
                    for (int j=0; j<part.count; j++) {
                        int row = part.first+j;
                        if (!v.isNull(row)) {
                            String value = v.dictionary()[(int)v.words()[row]];
                            words[at+j] = dict.computeIfAbsent(value, ignored -> dict.size());
                        }
                    }
                }
                at += part.count;
            }
            result[c] = new Vector(words,upper,dict == null ? null : dict.keySet().toArray(String[]::new),valid);
        }
        return result;
    }
}
