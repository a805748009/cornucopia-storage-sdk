package io.cornucopia.storage;

import java.math.*;
import java.util.Objects;

/**
 * One 64-bit word per value: raw IEEE bits for FLOAT64, dictionary index for UTF8,
 * low limb for DECIMAL128. Optional validity bytes: 0=null, 1=valid.
 * Input arrays are borrowed only during append. Returned vectors belong to the caller.
 */
public record Vector(long[] words, long[] upper, String[] dictionary, byte[] valid) {
    public Vector(long[] words) { this(words, null, null, null); }
    public Vector {
        Objects.requireNonNull(words);
        if (upper != null && upper.length != words.length || valid != null && valid.length != words.length)
            throw new IllegalArgumentException("column length mismatch");
    }
    public static Vector doubles(double... values) {
        long[] raw = new long[values.length];
        for (int i = 0; i < raw.length; i++) raw[i] = Double.doubleToRawLongBits(values[i]);
        return new Vector(raw);
    }
    public boolean isNull(int row) {
        Objects.checkIndex(row, words.length);
        return valid != null && valid[row] == 0;
    }
    public Object value(Schema.Field field, int row) {
        if (isNull(row)) return null;
        long word = words[row];
        return switch(field.type()) {
            case BOOLEAN -> word != 0;
            case FLOAT64 -> Double.longBitsToDouble(word);
            case UTF8 -> dictionary[(int)word];
            case DECIMAL128 -> new BigDecimal(integer(upper[row], word), field.scale());
            default -> word;
        };
    }
    private static BigInteger integer(long hi, long lo) {
        return BigInteger.valueOf(hi).shiftLeft(64).add(BigInteger.valueOf(lo >>> 1).shiftLeft(1))
                .add(BigInteger.valueOf(lo & 1));
    }

    void check(Schema.Field field, int n) {
        if (words.length != n || (dictionary != null) != (field.type() == Schema.Type.UTF8)
                || (upper != null) != (field.type() == Schema.Type.DECIMAL128))
            throw new IllegalArgumentException("column does not match " + field.name());
        if (dictionary != null) for (String s : dictionary) Objects.requireNonNull(s);
        BigInteger max = upper == null ? null : BigInteger.TEN.pow(field.precision());
        for (int i = 0; i < n; i++) {
            if (valid != null && valid[i] != 1) {
                if (valid[i] == 0 && field.nullable()) continue;
                throw new IllegalArgumentException("invalid validity: " + field.name());
            }
            long w = words[i];
            boolean ok = switch(field.type()) {
                case BOOLEAN -> w == 0 || w == 1;
                case INT16 -> (short)w == w;
                case INT32 -> (int)w == w;
                case UTF8 -> w >= 0 && w < dictionary.length;
                case DECIMAL128 -> integer(upper[i], w).abs().compareTo(max) < 0;
                default -> true;
            };
            if (!ok) throw new IllegalArgumentException("out of range: " + field.name() + " at " + i);
        }
    }
}
