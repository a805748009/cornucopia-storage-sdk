package io.cornucopia.storage;

import java.io.*;
import java.util.*;

/** Lossless, block-local transforms. Integer deltas intentionally wrap modulo 2^64. */
final class Codec {
    private static final long[] POWERS = {1,10,100,1000,10000,100000,1000000,1000000000};

    private static int exactScale(long[] data, int start, int n, long[] scaled) {
        for (int s = 0; s < POWERS.length; s++) {
            long factor = POWERS[s];
            int j = 0;
            for (; j < n; j++) {
                long bits = data[start+j];
                if (j > 0 && bits == data[start+j-1]) {
                    scaled[j] = scaled[j-1];
                    continue;
                }
                long v = Math.round(Double.longBitsToDouble(bits) * factor);
                if (Double.doubleToRawLongBits((double)v / factor) != bits) break;
                scaled[j] = v;
            }
            if (j == n) return s;
        }
        return -1;
    }

    private static void writeNumbers(DataOutputStream out, long[] data, int start, int n, boolean floating) throws IOException {
        // Reuse the exact conversion for deltas. A failed scale leaves scratch only.
        long[] delta = new long[n];
        int scale = floating ? exactScale(data, start, n, delta) : -1;
        out.writeByte(scale);
        long prev = 0, mask = 0;
        int divisible = 0;
        for (int j = 0; j < n; j++) {
            long v = scale >= 0 ? delta[j] : data[start+j];
            if (j == 0) out.writeLong(v);
            else {
                long d = v - prev;
                delta[j] = d;
                mask |= d;
                if (d != 0 && d % 100 == 0) divisible++;
            }
            prev = v;
        }
        if (mask == 0) {
            out.writeShort(0); // step and width
            return;
        }
        int step = divisible >= n / 10 && divisible > 0 ? 2 : 0;
        int first = 1;
        while (delta[first] == 0) first++;
        for (int s = POWERS.length-1; s > step; s--) {
            int j = first;
            while (j < n && delta[j] % POWERS[s] == 0) j++;
            if (j == n) { step = s; break; }
        }
        out.writeByte(step);
        byte[] rest = step == 2 ? new byte[n] : null;
        mask = 0;
        for (int j = 1; j < n; j++) {
            long d = delta[j];
            if (rest != null) {
                rest[j] = (byte)(d % 100);
                d /= 100;
            } else if (step != 0) d /= POWERS[step];
            delta[j] = (d << 1) ^ (d >> 63);
            mask |= delta[j];
        }
        int width = (71 - Long.numberOfLeadingZeros(mask)) / 8;
        out.writeByte(width);
        if (rest != null) out.write(rest, 1, n-1);
        byte[] plane = new byte[n];
        for (int k = 0; k < width; k++) {
            for (int j = 1; j < n; j++) plane[j] = (byte)(delta[j] >>> (k*8));
            out.write(plane, 1, n-1);
        }
    }

    private static long[] readNumbers(DataInputStream in, int n) throws IOException {
        int scale = in.readByte();
        long value = in.readLong();
        int step = in.readUnsignedByte(), width = in.readUnsignedByte();
        if (scale < -1 || scale >= POWERS.length || step >= POWERS.length || width > 8) throw new IOException("numeric frame");
        byte[] rest = step == 2 ? new byte[n] : null;
        if (rest != null) in.readFully(rest, 1, n-1);
        long[] data = new long[n];
        byte[] plane = new byte[n];
        for (int k = 0; k < width; k++) {
            in.readFully(plane, 1, n-1);
            for (int j = 1; j < n; j++) data[j] |= (plane[j] & 255L) << (k*8);
        }
        for (int j = 0; j < n; j++) {
            long u = data[j];
            value += ((u >>> 1) ^ -(u & 1)) * POWERS[step] + (rest == null ? 0 : rest[j]);
            data[j] = scale < 0 ? value : Double.doubleToRawLongBits((double)value / POWERS[scale]);
        }
        return data;
    }

    static byte[] encode(Schema schema, int[] group, Vector[] batch, int first, int n) throws IOException {
        var buffer = new ByteArrayOutputStream();
        var out = new DataOutputStream(buffer);
        for (int c : group) {
            Vector v = batch[c];
            out.writeBoolean(v.valid() != null);
            if (v.valid() != null) out.write(v.valid(), first, n);
            if (v.dictionary() != null) {
                // A batch may span many pages. Store only the distinct strings used on this page.
                Map<String,Integer> ids = new LinkedHashMap<>();
                long[] words = new long[n];
                for (int i = 0; i < n; i++) if (!v.isNull(first+i)) {
                    String s = v.dictionary()[(int)v.words()[first+i]];
                    words[i] = ids.computeIfAbsent(s, ignored -> ids.size());
                }
                out.writeInt(ids.size());
                for (String s : ids.keySet()) out.writeUTF(s);
                writeNumbers(out, words, 0, n, false);
            } else {
                writeNumbers(out, v.words(), first, n, schema.fields().get(c).type() == Schema.Type.FLOAT64);
                if (v.upper() != null) writeNumbers(out, v.upper(), first, n, false);
            }
        }
        return buffer.toByteArray();
    }

    static Vector[] decode(Schema schema, int[] group, int n, byte[] buffer) throws IOException {
        var in = new DataInputStream(new ByteArrayInputStream(buffer));
        Vector[] columns = new Vector[schema.fields().size()];
        for (int c : group) {
            var type = schema.fields().get(c).type();
            byte[] valid = null;
            if (in.readBoolean()) { valid = new byte[n]; in.readFully(valid); }
            String[] dict = null;
            if (type == Schema.Type.UTF8) {
                int count = in.readInt();
                if (count < 0 || count > n) throw new IOException("dictionary size");
                dict = new String[count];
                for (int i = 0; i < count; i++) dict[i] = in.readUTF();
            }
            long[] words = readNumbers(in, n);
            long[] upper = type == Schema.Type.DECIMAL128 ? readNumbers(in, n) : null;
            columns[c] = new Vector(words, upper, dict, valid);
        }
        if (in.available() != 0) throw new IOException("trailing data in frame");
        return columns;
    }
}
