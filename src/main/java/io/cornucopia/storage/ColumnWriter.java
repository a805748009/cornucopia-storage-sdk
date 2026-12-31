package io.cornucopia.storage;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import static java.nio.file.StandardOpenOption.*;
import static io.cornucopia.storage.Format.*;

/** Single-writer, explicit commits. Mutations see previous pending writes in call order. */
public final class ColumnWriter implements AutoCloseable {
    private final FileChannel file;
    private final Schema schema;
    private final int level;
    private final int[][] groups;
    private final Map<String,Series> keys;
    private final ByteArrayOutputStream index = new ByteArrayOutputStream();
    private long end, position;
    private boolean failed;

    public static ColumnWriter create(Path path, Schema schema, int compressionLevel) throws IOException {
        Objects.requireNonNull(schema);
        return new ColumnWriter(path, schema, compressionLevel);
    }
    public static ColumnWriter openAppend(Path path, int compressionLevel) throws IOException {
        return new ColumnWriter(path, null, compressionLevel);
    }
    public Schema schema() { return schema; }

    private static Object identity(Path path) throws IOException {
        return Files.readAttributes(path,BasicFileAttributes.class).fileKey();
    }

    static FileChannel lock(Path path, boolean create) throws IOException {
        Object before = create ? null : identity(path);
        var channel = create ? FileChannel.open(path, CREATE_NEW, READ, WRITE) : FileChannel.open(path, READ, WRITE);
        try {
            // Lock outside data extents so Windows readers can still use positional reads.
            if (channel.tryLock(Long.MAX_VALUE-1,1,false) == null) throw new IOException("busy writer");
            if (!create) {
                if (!Files.notExists(Compactor.staging(path.toRealPath()),LinkOption.NOFOLLOW_LINKS))
                    throw new IOException("compaction pending: " + path);
                if (!Objects.equals(before,identity(path))) throw new IOException("file replaced while opening");
            }
            return channel;
        } catch (Throwable t) { channel.close(); throw t; }
    }

    private ColumnWriter(Path path, Schema definition, int level) throws IOException {
        if (level < 1 || level > 19) throw new IllegalArgumentException("level must be 1..19");
        this.level = level;
        file = lock(path,definition != null);
        try {
            if (definition == null) {
                var state = Format.open(file);
                schema = state.schema();
                end = state.end();
                keys = state.keys();
                file.truncate(end);
            } else {
                schema = definition;
                keys = new LinkedHashMap<>();
                end = Format.header(file, definition);
                file.force(true);
            }
            position = end + POINTER;
            groups = schema.groups();
        } catch (Throwable t) { file.close(); throw t; }
    }

    private void check() throws IOException {
        if (!file.isOpen() || failed) throw new IOException("writer closed or failed");
    }

    private int validate(Vector[] columns, long low, long high) {
        if (columns.length != schema.fields().size()) throw new IllegalArgumentException("wrong field count");
        int n = columns[0].words().length;
        for (int c = 0; c < columns.length; c++) columns[c].check(schema.fields().get(c), n);
        if (schema.orderColumn() >= 0) {
            Vector order = columns[schema.orderColumn()];
            for (int i=0; i<n; i++) {
                long x = order.words()[i];
                if (order.isNull(i) || x<low || x>high) throw new IllegalArgumentException("invalid order at " + i);
                low = x;
            }
        }
        return n;
    }

    public void append(String key, Vector... columns) throws IOException {
        check();
        Series s = keys.get(Objects.requireNonNull(key));
        boolean empty = s == null || s.pages.isEmpty();
        validate(columns,empty ? Long.MIN_VALUE : s.pages.getLast().max(),Long.MAX_VALUE);
        writePages(key,empty ? 0 : s.pages.size(),0,columns);
    }

    /** Immutable compressed page. Only the issuing writer may append it. */
    public static final class PreparedPage {
        private final Object owner;
        private final int count;
        private final long min, max;
        private final byte[][] blocks;
        private final int[] lengths;

        private PreparedPage(Object owner, int count, long min, long max, int groups) {
            this.owner = owner;
            this.count = count;
            this.min = min;
            this.max = max;
            blocks = new byte[groups][];
            lengths = new int[groups];
        }
    }

    private final Object encoder = new Object();

    /** CPU only. May be called concurrently, including while the single writer appends earlier pages. */
    public PreparedPage preparePage(Vector... columns) throws IOException {
        int n = validate(columns, Long.MIN_VALUE, Long.MAX_VALUE);
        if (n < 1 || n > schema.pageRows()) throw new IllegalArgumentException("expected one nonempty page");
        long[] order = schema.orderColumn() < 0 ? null : columns[schema.orderColumn()].words();
        var result = new PreparedPage(encoder, n, order == null ? 0 : order[0],
                order == null ? 0 : order[n-1], groups.length);
        for (int g=0; g<groups.length; g++) {
            byte[] raw = Codec.encode(schema,groups[g],columns,0,n);
            result.lengths[g] = raw.length;
            result.blocks[g] = Format.compress(raw,level);
        }
        return result;
    }

    /** Single writer only. Enforces the same per-key ordering and commit protocol as append. */
    public void appendPrepared(String key, PreparedPage batch) throws IOException {
        check();
        if (batch.owner != encoder) throw new IllegalArgumentException("page belongs to another writer");
        Series s = keys.computeIfAbsent(Objects.requireNonNull(key), ignored -> new Series());
        if (!s.pages.isEmpty() && batch.min < s.pages.getLast().max()) throw new IllegalArgumentException("invalid order");
        DataOutputStream out = begin(key);
        out.writeInt(1);
        out.writeInt(batch.count);
        out.writeLong(batch.min);
        out.writeLong(batch.max);
        var frames = new Frame[groups.length];
        for (int g=0; g<groups.length; g++) {
            byte[] block = batch.blocks[g];
            Format.write(file, ByteBuffer.wrap(block), position);
            frames[g] = new Frame(position, block.length, batch.lengths[g], crc(block));
            frameInfo(out,frames[g]);
            position += block.length;
        }
        s.add(new Page(s.size,batch.count,batch.min,batch.max,frames));
        finish();
    }

    /** Read back the current page, including pending writes, without exposing them to other readers.
     *  Like append, this must only be called from the single writer thread. */
    public Vector[] readPage(String key, int page) throws IOException {
        check();
        Series s = keys.get(key);
        if (s == null) throw new NoSuchElementException(key);
        return PageBatch.decode(file, schema, groups, s.pages.get(page));
    }

    /** Replace all rows, creating the key if absent. A zero-length batch retains an empty key. */
    public void replaceKey(String key, Vector... columns) throws IOException {
        check();
        Series s = keys.get(Objects.requireNonNull(key));
        validate(columns,Long.MIN_VALUE,Long.MAX_VALUE);
        writePages(key,0,s == null ? 0 : s.pages.size(),columns);
    }

    /** Delete the key and all of its pages. No commit record is generated for a missing key. */
    public boolean deleteKey(String key) throws IOException {
        check();
        if (!keys.containsKey(Objects.requireNonNull(key))) return false;
        begin(key).writeInt(DROP);
        keys.remove(key);
        finish();
        return true;
    }

    /** Replace every row in the inclusive interval, including all ties. Return the number removed. */
    public long replaceRange(String key, long low, long high, Vector... columns) throws IOException {
        Objects.requireNonNull(columns);
        return change(key,low,high,columns);
    }

    /** Delete an inclusive interval. The key survives even when all its rows are deleted. */
    public long deleteRange(String key, long low, long high) throws IOException {
        return change(key,low,high,null);
    }

    // First page whose maximum >= low, or first whose minimum > high for an upper bound.
    private static int bound(List<Page> pages, long value, boolean upper) {
        int a=0, z=pages.size();
        while (a<z) {
            int m=(a+z)>>>1;
            Page p=pages.get(m);
            if (upper ? p.min()<=value : p.max()<value) a=m+1;
            else z=m;
        }
        return a;
    }

    private long change(String key, long low, long high, Vector[] columns) throws IOException {
        check();
        if (schema.orderColumn()<0) throw new IllegalStateException("unordered schema");
        if (low>high) throw new IllegalArgumentException("inverted range");
        Series s = keys.get(Objects.requireNonNull(key));
        if (s == null) throw new NoSuchElementException(key);
        int n = columns == null ? 0 : validate(columns,low,high);
        var pages = s.pages;
        int a = bound(pages,low,false), z = bound(pages,high,true);
        if (a == z) {
            if (n == 0) return 0;
            // Backfilling the edge of a partially occupied page should not add a tiny page.
            int free = schema.pageRows()-n;
            if (a>0 && pages.get(a-1).count()<=free) a--;
            else if (z<pages.size() && pages.get(z).count()<=free) z++;
            else {
                writePages(key,a,0,columns);
                return 0;
            }
        }
        Page first = pages.get(a), last = pages.get(z-1);
        long removed = last.base()+last.count()-first.base();
        var batch = new PageBatch();
        Vector[] left = null;
        if (first.min()<low) {
            left = PageBatch.decode(file,schema,groups,first);
            long[] order = left[schema.orderColumn()].words();
            int i=0;
            while (i<order.length && order[i]<low) i++;
            batch.add(left,0,i);
            removed -= i;
        }
        batch.add(columns,0,n);
        if (last.max()>high) {
            var right = last==first && left!=null ? left : PageBatch.decode(file,schema,groups,last);
            long[] order = right[schema.orderColumn()].words();
            int i=order.length;
            while (i>0 && order[i-1]>high) i--;
            batch.add(right,i,order.length-i);
            removed -= order.length-i;
        }
        if (removed==0 && n==0) return 0;
        // A cross-page backfill can leave a short final page beside a short suffix from
        // the preceding deletion. Absorb that suffix only when it saves a whole page.
        int tail = batch.rows() % schema.pageRows();
        if (n>removed && tail>0 && z<pages.size()) {
            Page next = pages.get(z);
            if (next.count()<=schema.pageRows()-tail) {
                batch.add(PageBatch.decode(file,schema,groups,next),0,next.count());
                z++;
            }
        }
        writePages(key,a,z-a,batch.join(schema));
        return removed;
    }

    private DataOutputStream begin(String key) throws IOException {
        failed = true;
        if (index.size()==0) Format.write(file,ByteBuffer.allocate(POINTER),end);
        var out = new DataOutputStream(index);
        out.writeUTF(key);
        return out;
    }

    private void finish() throws IOException {
        if (index.size()>LIMIT) throw new IOException("commit smaller batches");
        failed = false;
    }

    static void frameInfo(DataOutputStream out, Frame frame) throws IOException {
        out.writeInt(frame.stored());
        out.writeInt(frame.decoded());
        out.writeInt(frame.crc());
    }

    private void writePages(String key, int fromPage, int remove, Vector[] columns) throws IOException {
        int n = columns==null ? 0 : columns[0].words().length;
        long[] order = schema.orderColumn()<0 || n==0 ? null : columns[schema.orderColumn()].words();
        Series s = keys.computeIfAbsent(key, ignored -> new Series());
        DataOutputStream out = begin(key);
        if (remove!=0 || fromPage!=s.pages.size()) {
            out.writeInt(SPLICE);
            out.writeInt(fromPage);
            out.writeInt(remove);
        }
        int count = Math.ceilDiv(n,schema.pageRows());
        out.writeInt(count);
        var insert = new ArrayList<Page>(count);
        for (int from=0; from<n; ) {
            int size = Math.min(n-from,schema.pageRows());
            long min = order==null ? 0 : order[from];
            long max = order==null ? 0 : order[from+size-1];
            out.writeInt(size);
            out.writeLong(min);
            out.writeLong(max);
            var frames = new Frame[groups.length];
            for (int g=0; g<groups.length; g++) {
                byte[] raw = Codec.encode(schema,groups[g],columns,from,size);
                Frame frame = Format.store(file,position,raw,level);
                frameInfo(out,frame);
                frames[g] = frame;
                position += frame.stored();
            }
            insert.add(new Page(0,size,min,max,frames));
            from += size;
        }
        s.splice(fromPage,remove,insert);
        finish();
    }

    public void flush() throws IOException { check(); file.force(false); }

    /** Returns the committed byte boundary. An I/O failure during commit requires reopening to determine state. */
    public long commit() throws IOException {
        check();
        if (index.size() != 0) {
            failed = true;
            end = Format.commit(file, end, position, index.toByteArray());
            position = end + POINTER;
            index.reset();
            failed = false;
        }
        return end;
    }

    /** Close active writers first. Copy live compressed frames, then atomically replace the original path. */
    public static StorageStats compact(Path path) throws IOException {
        return Compactor.run(path.toAbsolutePath());
    }

    @Override public void close() throws IOException {
        if (file.isOpen()) {
            try { if (!failed && index.size() > 0) file.truncate(end); }
            finally { file.close(); }
        }
    }
}
