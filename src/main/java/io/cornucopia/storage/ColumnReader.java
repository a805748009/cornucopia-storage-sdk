package io.cornucopia.storage;

import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import static io.cornucopia.storage.Format.*;

/** Thread-safe, read-only snapshot of committed segments. Open another reader to see later commits. */
public final class ColumnReader implements AutoCloseable {
    public enum Match { EXACT, FLOOR, CEILING }
    public enum Tie { FIRST, LAST }
    public record Stats(long rows, int pages, Long min, Long max) {}
    public record Row(long index, Object[] values) {}
    public record Metrics(long frames, long bytesRead, long hits, long cacheBytes) {}
    @FunctionalInterface public interface Visitor {
        /** Vectors contain one page, consume only [from,to). Return false to stop. */
        boolean visit(long base, int from, int to, Vector[] columns) throws IOException;
    }
    private record Block(Vector[] vectors, long bytes) {}
    private final Path path;
    private final FileChannel file;
    private final Index state;
    private final Schema schema;
    private final int[][] groups;
    private final long budget;
    private final LinkedHashMap<Long,Block> cache = new LinkedHashMap<>(64,0.75f,true);
    private final LongAdder frames = new LongAdder(), bytes = new LongAdder(), hits = new LongAdder();
    private long weight;
    private volatile byte[] prefetched;

    public ColumnReader(Path path, long cacheBytes) throws IOException {
        if (cacheBytes < 0) throw new IllegalArgumentException("negative cache");
        budget = cacheBytes;
        this.path = path;
        file = FileChannel.open(path);
        try {
            state = Format.open(file);
            schema = state.schema();
            groups = schema.groups();
        } catch (Throwable t) { file.close(); throw t; }
    }

    private ColumnReader(ColumnReader source, long cacheBytes) throws IOException {
        if (cacheBytes < 0) throw new IllegalArgumentException("negative cache");
        if (!source.file.isOpen()) throw new IOException("closed reader");
        path = source.path;
        state = source.state;
        schema = source.schema;
        groups = source.groups;
        budget = cacheBytes;
        file = FileChannel.open(path);
    }

    /** Share this committed index with an independently closeable channel and cache.
     * The caller must keep the path bound to the same file. Later appends are invisible. */
    public ColumnReader fork(long cacheBytes) throws IOException { return new ColumnReader(this, cacheBytes); }

    public Schema schema() { return schema; }
    /** Snapshot totals, including historical indexes but excluding any uncommitted tail. */
    public StorageStats storageStats() { return state.stats(); }
    public long committedBytes() { return state.end(); }
    /** Buffer the compressed snapshot for dense scans. Separate from the decoded block cache.
     * Returns false without reading if it exceeds the caller's limit or the single-buffer limit. */
    public synchronized boolean prefetch(long maxBytes) throws IOException {
        if (!file.isOpen()) throw new IOException("closed reader");
        if (state.end() > Math.min(maxBytes, Format.LIMIT)) return false;
        if (prefetched == null) {
            // Bound NIO's per-thread temporary direct buffer even for a large heap snapshot.
            var buffer = java.nio.ByteBuffer.allocate((int)state.end());
            while (buffer.position() < buffer.capacity()) {
                buffer.limit(Math.min(buffer.capacity(), buffer.position() + (1 << 20)));
                if (file.read(buffer, buffer.position()) < 0) throw new EOFException("truncated snapshot");
            }
            prefetched = buffer.array();
            bytes.add(state.end());
        }
        return true;
    }
    public synchronized void releasePrefetch() { prefetched = null; }
    public Set<String> keys() { return Collections.unmodifiableSet(state.keys().keySet()); }
    public synchronized Metrics metrics() { return new Metrics(frames.sum(),bytes.sum(),hits.sum(),weight); }

    public Stats stats(String key) {
        Series s = series(key);
        boolean ordered = s.size > 0 && schema.orderColumn() >= 0;
        return new Stats(s.size,s.pages.size(),ordered ? s.pages.getFirst().min() : null,ordered ? s.pages.getLast().max() : null);
    }
    /** Can this inclusive prefix be read from page zero alone, including ties? */
    public boolean fitsFirstPage(String key, long through) {
        if (schema.orderColumn() < 0) throw new IllegalStateException("unordered schema");
        var pages = series(key).pages;
        return !pages.isEmpty() && (pages.size() == 1 || pages.getFirst().max() > through);
    }
    private Series series(String key) {
        Series s = state.keys().get(key);
        if (s == null) throw new NoSuchElementException(key);
        return s;
    }

    private Vector[] block(Page page, int g, boolean bypass) throws IOException {
        if (!file.isOpen()) throw new IOException("closed reader");
        Frame f = page.frames()[g];
        if (!bypass && budget > 0) synchronized(this) {
            Block found = cache.get(f.offset());
            if (found != null) { hits.increment(); return found.vectors; }
        }
        byte[] snapshot = prefetched;
        Vector[] data = Codec.decode(schema, groups[g], page.count(), Format.inflate(file,f,snapshot));
        frames.increment();
        if (snapshot == null) bytes.add(f.stored());
        if (!bypass && budget > 0) {
            long cost = 160 + 8L*data.length;
            for (int c : groups[g]) {
                Vector v = data[c];
                cost += 96 + (long)page.count() * (8 + (v.valid() != null ? 1 : 0) + (v.upper() != null ? 8 : 0));
                if (v.dictionary() != null) for (String s : v.dictionary()) cost += 64 + 2L*s.length();
            }
            if (cost <= budget) synchronized(this) {
                if (file.isOpen() && !cache.containsKey(f.offset())) {
                    cache.put(f.offset(), new Block(data,cost));
                    weight += cost;
                    while (weight > budget) weight -= cache.pollFirstEntry().getValue().bytes;
                }
            }
        }
        return data;
    }

    /** Full scans bypass the point cache. Projected pages return copies of cached arrays. */
    public Vector[] readPage(String key, int index, int... columns) throws IOException {
        Page p = series(key).pages.get(index);
        if (columns.length == 0) {
            Vector[] all = new Vector[schema.fields().size()];
            for (int g = 0; g < groups.length; g++) {
                var data = block(p,g,true);
                for (int c : groups[g]) all[c] = data[c];
            }
            return all;
        }
        Vector[][] decoded = new Vector[groups.length][];
        Vector[] result = new Vector[columns.length];
        for (int i = 0; i < columns.length; i++) {
            int c = columns[i], g = schema.fields().get(c).group();
            if (decoded[g] == null) decoded[g] = block(p,g,false);
            Vector v = decoded[g][c];
            result[i] = budget == 0 ? v : new Vector(v.words().clone(),
                    v.upper() == null ? null : v.upper().clone(),
                    v.dictionary() == null ? null : v.dictionary().clone(),
                    v.valid() == null ? null : v.valid().clone());
        }
        return result;
    }

    public void verify() throws IOException {
        for (var entry : state.keys().entrySet()) {
            var pages = entry.getValue().pages;
            for (int i = 0; i < pages.size(); i++) {
                Page page = pages.get(i);
                var columns = readPage(entry.getKey(),i);
                for (int c = 0; c < columns.length; c++) columns[c].check(schema.fields().get(c),page.count());
                if (schema.orderColumn() >= 0) {
                    Vector v = columns[schema.orderColumn()];
                    long[] w = v.words();
                    if (w[0] != page.min() || w[w.length-1] != page.max()) throw new IOException("wrong page bounds");
                    for (int j=0;j<w.length;j++) if (v.isNull(j) || (j>0 && w[j]<w[j-1])) throw new IOException("index order");
                }
            }
        }
    }

    // Lower/upper bounds operate on page maxima first, then on the ordered column only.
    private long bound(Series s, long k, boolean upper) throws IOException {
        int order = schema.orderColumn();
        if (order < 0) throw new IllegalStateException("unordered schema");
        int lo = 0, hi = s.pages.size();
        while (lo < hi) {
            int m = (lo+hi) >>> 1;
            long v = s.pages.get(m).max();
            if (v < k || upper && v == k) lo = m+1;
            else hi = m;
        }
        if (lo == s.pages.size()) return s.size;
        Page page = s.pages.get(lo);
        long[] a = block(page,schema.fields().get(order).group(),false)[order].words();
        lo = 0; hi = a.length;
        while (lo < hi) {
            int m = (lo+hi) >>> 1;
            if (a[m] < k || upper && a[m] == k) lo = m+1;
            else hi = m;
        }
        return page.base()+lo;
    }

    private static int locate(Series s, long index) {
        Objects.checkIndex(index,s.size);
        int lo = 0, hi = s.pages.size();
        while (lo+1 < hi) {
            int m = (lo+hi) >>> 1;
            if (s.pages.get(m).base() <= index) lo = m;
            else hi = m;
        }
        return lo;
    }

    private long valueAt(Series s, long index) throws IOException {
        Page p = s.pages.get(locate(s,index));
        int c = schema.orderColumn();
        return block(p,schema.fields().get(c).group(),false)[c].words()[(int)(index-p.base())];
    }

    /** Returns -1 for a missing key or no match. Duplicates may cross page and commit boundaries. */
    public long seek(String key, long target, Match match, Tie tie) throws IOException {
        Objects.requireNonNull(match);
        Objects.requireNonNull(tie);
        Series s = state.keys().get(key);
        if (s == null || s.size == 0) return -1;
        boolean last = match == Match.FLOOR || match == Match.EXACT && tie == Tie.LAST;
        long at = bound(s,target,last) - (last ? 1 : 0);
        if (at < 0 || at == s.size) return -1;
        if (match == Match.EXACT) return valueAt(s,at) == target ? at : -1;
        if (last == (tie == Tie.LAST)) return at;
        long found = valueAt(s,at);
        if (last) return at == 0 || valueAt(s,at-1) != found ? at : bound(s,found,false);
        return at+1 == s.size || valueAt(s,at+1) != found ? at : bound(s,found,true)-1;
    }

    public Row readAt(String key, long row, int... projection) throws IOException {
        Series s = series(key);
        Page p = s.pages.get(locate(s,row));
        Object[] values = new Object[projection.length == 0 ? schema.fields().size() : projection.length];
        Vector[][] decoded = new Vector[groups.length][];
        for (int i=0;i<values.length;i++) {
            int c = projection.length == 0 ? i : projection[i];
            Schema.Field field = schema.fields().get(c);
            if (decoded[field.group()] == null) decoded[field.group()] = block(p,field.group(),false);
            values[i] = decoded[field.group()][c].value(field,(int)(row-p.base()));
        }
        return new Row(row,values);
    }

    public Row[] lookupMany(String[] keys, long target, Match match, Tie tie, int... columns) throws IOException {
        Row[] out = new Row[keys.length];
        for (int i = 0; i < keys.length; i++) {
            long row = seek(keys[i],target,match,tie);
            if (row >= 0) out[i] = readAt(keys[i],row,columns);
        }
        return out;
    }

    /** Inclusive ordered endpoints. All matching rows retain their original order. */
    public void range(String key, long low, long high, Visitor visitor, int... columns) throws IOException {
        if (low > high) throw new IllegalArgumentException("inverted range");
        Series s = series(key);
        long from = bound(s,low,false), to = bound(s,high,true);
        if (from == to) return;
        for (int i=locate(s,from);i<s.pages.size();i++) {
            Page p = s.pages.get(i);
            if (p.base() >= to) break;
            if (!visitor.visit(p.base(), (int)Math.max(0,from-p.base()), (int)Math.min(p.count(),to-p.base()),
                    readPage(key,i,columns))) break;
        }
    }

    @Override public synchronized void close() throws IOException {
        prefetched = null;
        cache.clear();
        weight = 0;
        file.close();
    }
}
