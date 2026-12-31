package io.cornucopia.storage;

import com.github.luben.zstd.Zstd;
import java.io.*;
import java.nio.*;
import java.nio.channels.FileChannel;
import java.util.*;
import java.util.zip.CRC32C;

/** CST1. A segment's reserved pointer is populated only after its data and index are durable. */
final class Format {
    static final long MAGIC = 0x4353543100000001L;
    static final int POINTER = 24, LIMIT = 64 << 20;
    // Non-negative page counts retain the original append-only representation.
    static final int SPLICE = -1, DROP = -2;
    record Frame(long offset, int stored, int decoded, int crc) {}
    record Page(long base, int count, long min, long max, Frame[] frames) {}
    static final class Series {
        final ArrayList<Page> pages = new ArrayList<>();
        long size;
        void add(Page page) throws IOException {
            if (page.base != size || page.min > page.max || !pages.isEmpty() && page.min < pages.getLast().max)
                throw new IOException("index ordering");
            pages.add(page);
            size += page.count;
        }
        // Replace [from, from+remove) in a single key. Remaining frames keep their file offsets.
        void splice(int from, int remove, List<Page> insert) throws IOException {
            if (from < 0 || remove < 0 || from > pages.size() - remove)
                throw new IOException("invalid splice bounds");
            long base = from == pages.size() ? size : pages.get(from).base;
            long prev = from == 0 ? Long.MIN_VALUE : pages.get(from-1).max;
            for (int i=0; i<insert.size(); i++) {
                Page p = insert.get(i);
                if (p.min < prev || p.max < p.min) throw new IOException("splice ordering");
                insert.set(i, new Page(base,p.count,p.min,p.max,p.frames));
                base += p.count;
                prev = p.max;
            }
            int next = from+remove;
            if (next < pages.size() && prev > pages.get(next).min) throw new IOException("splice boundary");
            pages.subList(from,next).clear();
            pages.addAll(from,insert);
            for (int i=from+insert.size(); i<pages.size(); i++) {
                Page p = pages.get(i);
                if (p.base == base) return; // remaining rows have not shifted
                pages.set(i,new Page(base,p.count,p.min,p.max,p.frames));
                base += p.count;
            }
            size = base;
        }
    }
    record Index(Schema schema, Map<String,Series> keys, long end, long dataBytes, long commits) {
        StorageStats stats() {
            long live = 0, rows = 0, pages = 0;
            for (Series s : keys.values()) {
                rows += s.size;
                pages += s.pages.size();
                for (Page p : s.pages) for (Frame f : p.frames) live += f.stored;
            }
            return new StorageStats(end,live,dataBytes-live,end-dataBytes,commits,keys.size(),pages,rows);
        }
    }

    static int crc(byte[] bytes) {
        var crc = new CRC32C();
        crc.update(bytes);
        return (int)crc.getValue();
    }
    static byte[] read(FileChannel file, long at, int n) throws IOException {
        if (n < 0 || n > LIMIT || at < 0) throw new IOException("invalid block bounds");
        ByteBuffer buf = ByteBuffer.allocate(n);
        while (buf.hasRemaining()) if (file.read(buf, at + buf.position()) < 0) throw new EOFException("truncated at " + at);
        return buf.array();
    }
    static void write(FileChannel file, ByteBuffer buf, long pos) throws IOException {
        while (buf.hasRemaining()) file.write(buf, pos + buf.position());
    }
    static long header(FileChannel file, Schema schema) throws IOException {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        out.writeInt(schema.orderColumn());
        out.writeInt(schema.pageRows());
        out.writeInt(schema.fields().size());
        for (var f : schema.fields()) {
            out.writeUTF(f.name());
            out.writeUTF(f.type().name());
            out.writeBoolean(f.nullable());
            out.writeInt(f.group());
            out.writeInt(f.precision());
            out.writeInt(f.scale());
        }
        byte[] data = bytes.toByteArray();
        write(file, ByteBuffer.allocate(16).putLong(MAGIC).putInt(data.length).putInt(crc(data)).flip(), 0);
        write(file, ByteBuffer.wrap(data), 16);
        return 16L + data.length;
    }

    static byte[] compress(byte[] raw, int level) throws IOException {
        if (raw.length > LIMIT) throw new IOException("block exceeds 64 MiB");
        byte[] data = Zstd.compress(raw, level);
        return data.length >= raw.length ? raw : data;
    }

    static Frame store(FileChannel file, long pos, byte[] raw, int level) throws IOException {
        byte[] data = compress(raw,level);
        write(file, ByteBuffer.wrap(data), pos);
        return new Frame(pos, data.length, raw.length, crc(data));
    }

    static byte[] inflate(FileChannel file, Frame f) throws IOException {
        return inflate(file, f, null);
    }

    static byte[] inflate(FileChannel file, Frame f, byte[] snapshot) throws IOException {
        if (f.decoded < f.stored || f.decoded > LIMIT || f.stored <= 0) throw new IOException("invalid frame");
        byte[] data = snapshot == null ? read(file, f.offset, f.stored) : snapshot;
        int offset = snapshot == null ? 0 : (int)f.offset;
        var checksum = new CRC32C();
        checksum.update(data, offset, f.stored);
        if ((int)checksum.getValue() != f.crc) throw new IOException("checksum mismatch at " + f.offset);
        if (f.stored == f.decoded) return snapshot == null ? data : Arrays.copyOfRange(data, offset, offset + f.stored);
        byte[] out = new byte[f.decoded];
        try {
            if (Zstd.decompressByteArray(out, 0, out.length, data, offset, f.stored) != f.decoded)
                throw new IOException("invalid decoded length");
        } catch (RuntimeException e) { throw new IOException("decompression at " + f.offset, e); }
        return out;
    }

    static long commit(FileChannel file, long start, long pos, byte[] index) throws IOException {
        Frame f = store(file, pos, index, 4);
        file.force(true);
        var ptr = ByteBuffer.allocate(POINTER);
        ptr.putLong(pos).putInt(f.stored).putInt(f.decoded).putInt(f.crc);
        ptr.putInt(crc(Arrays.copyOf(ptr.array(), POINTER-4)));
        write(file, ptr.flip(), start);
        file.force(true);
        return pos + f.stored;
    }

    static Index open(FileChannel file) throws IOException {
        try {
            var h = ByteBuffer.wrap(read(file, 0, 16));
            if (h.getLong() != MAGIC) throw new IOException("unknown format/version");
            byte[] data = read(file, 16, h.getInt());
            if (crc(data) != h.getInt()) throw new IOException("schema checksum");
            var in = new DataInputStream(new ByteArrayInputStream(data));
            int order = in.readInt(), rows = in.readInt(), count = in.readInt();
            if (count < 1 || count > 512) throw new IOException("field count");
            List<Schema.Field> fields = new ArrayList<>();
            for (int c = 0; c < count; c++) fields.add(new Schema.Field(in.readUTF(), Schema.Type.valueOf(in.readUTF()),
                    in.readBoolean(), in.readInt(), in.readInt(), in.readInt()));
            Schema schema = new Schema(fields, order, rows);
            int groups = schema.groups().length;
            long end = 16L + data.length, size = file.size(), dataBytes = 0, commits = 0;
            var keys = new LinkedHashMap<String, Series>();
            while (size - end >= POINTER) {
                byte[] b;
                try { b = read(file, end, POINTER); }
                catch (EOFException truncated) {
                    // A writer can discard the pending segment while this snapshot opens.
                    if (file.size() == end) break;
                    throw truncated;
                }
                ByteBuffer p = ByteBuffer.wrap(b);
                Frame index = new Frame(p.getLong(), p.getInt(), p.getInt(), p.getInt());
                int check = p.getInt();
                if (index.offset == 0 && Arrays.equals(b, new byte[POINTER])) break;
                long cursor = end + POINTER;
                if (check != crc(Arrays.copyOf(b, POINTER-4)) || index.offset < cursor || index.stored <= 0)
                    throw new IOException("invalid commit at " + end);
                if (index.offset > size - index.stored) {
                    // A complete commit may have arrived after the initial length was sampled.
                    if (index.offset <= file.size() - index.stored) break;
                    throw new IOException("truncated commit at " + end);
                }
                dataBytes += index.offset - cursor;
                commits++;
                var meta = new DataInputStream(new ByteArrayInputStream(inflate(file, index)));
                while (meta.available() > 0) {
                    String key = meta.readUTF();
                    int tag = meta.readInt();
                    if (tag == DROP) {
                        if (keys.remove(key) == null) throw new IOException("missing deleted key");
                        continue;
                    }
                    Series series = keys.computeIfAbsent(key, k -> new Series());
                    int from = 0, remove = 0, pages = tag;
                    ArrayList<Page> patch = null;
                    if (tag == SPLICE) {
                        from = meta.readInt();
                        remove = meta.readInt();
                        pages = meta.readInt();
                        patch = new ArrayList<>();
                    }
                    if (pages < 0) throw new IOException("invalid page count");
                    for (int i = 0; i < pages; i++) {
                        int n = meta.readInt();
                        if (n < 1 || n > rows) throw new IOException("invalid row count");
                        long min = meta.readLong(), max = meta.readLong();
                        Frame[] frames = new Frame[groups];
                        for (int g = 0; g < groups; g++) {
                            Frame f = new Frame(cursor, meta.readInt(), meta.readInt(), meta.readInt());
                            if (f.stored <= 0 || f.decoded < f.stored || f.decoded > LIMIT || f.stored > index.offset - cursor)
                                throw new IOException("invalid frame at " + cursor);
                            frames[g] = f;
                            cursor += f.stored;
                        }
                        var page = new Page(series.size,n,min,max,frames);
                        if (patch == null) series.add(page);
                        else patch.add(page);
                    }
                    if (patch != null) series.splice(from,remove,patch);
                }
                if (cursor != index.offset) throw new IOException("index/data length mismatch");
                end = index.offset + index.stored;
            }
            if (size > end && size-end < POINTER && !Arrays.equals(read(file,end,(int)(size-end)),new byte[(int)(size-end)]))
                throw new IOException("partial commit");
            return new Index(schema, keys, end, dataBytes, commits);
        } catch (IllegalArgumentException e) { throw new IOException("bad schema", e); }
    }
}
