package io.cornucopia.storage;

import static io.cornucopia.storage.Schema.Type.*;
import static io.cornucopia.storage.ColumnReader.Match.*;
import static io.cornucopia.storage.ColumnReader.Tie.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.io.*;
import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.*;

class StorageTest {
    @TempDir Path dir;
    Path path;
    final Schema ordered = new Schema(List.of(new Schema.Field("tick",INT64,false,0),
            new Schema.Field("reading",FLOAT64,true,1)),0,2);

    @BeforeEach void setup() { path = dir.resolve("sample.cst"); }

    @Test void parallelPreparationKeepsTheAppendFormatAndOrdering() throws Exception {
        Path ref = dir.resolve("plain.cst");
        try (var writer = ColumnWriter.create(path, ordered, 6);
             var plain = ColumnWriter.create(ref, ordered, 6);
             var pool = Executors.newFixedThreadPool(4)) {
            var jobs = new ArrayList<Future<ColumnWriter.PreparedPage>>();
            for (int i=0; i<50; i++) {
                var vectors = new Vector[]{new Vector(new long[]{i,i+1}), Vector.doubles(i, -i)};
                jobs.add(pool.submit(() -> writer.preparePage(vectors)));
                plain.append("x",vectors);
            }
            for (var job : jobs) writer.appendPrepared("x",job.get());
            assertArrayEquals(new long[]{49,50},writer.readPage("x",49)[0].words());
            try (var reader = new ColumnReader(path,0)) {
                assertTrue(reader.keys().isEmpty());
            }
            assertThrows(IllegalArgumentException.class, () -> writer.appendPrepared("x", jobs.getFirst().get()));
            assertThrows(IllegalArgumentException.class, () -> plain.appendPrepared("y", jobs.getFirst().get()));
            assertThrows(IllegalArgumentException.class, () ->
                writer.preparePage(new Vector(new long[]{1,2,3}),Vector.doubles(1,2,3)));
            writer.commit();
            plain.commit();
        }
        assertEquals(-1L,Files.mismatch(ref,path));
        try (var reader = new ColumnReader(path,0)) {
            reader.verify();
            assertEquals(100,reader.stats("x").rows());
        }
    }

    @Test void prefetchIsBoundedAndKeepsTheOriginalReaderSnapshot() throws Exception {
        try (var w = ColumnWriter.create(path, ordered, 3)) {
            w.append("A", new Vector(new long[]{1,2,2,3}), Vector.doubles(10,20,30,40));
            w.commit();
            try (var r = new ColumnReader(path, 0)) {
                long size = r.committedBytes();
                w.append("A", new Vector(new long[]{4}), Vector.doubles(50));
                w.commit();
                assertFalse(r.prefetch(size - 1));
                assertEquals(0, r.metrics().bytesRead());
                assertTrue(r.prefetch(size));
                assertTrue(r.prefetch(size));
                assertEquals(4, r.stats("A").rows());
                assertEquals(2, r.seek("A", 2, EXACT, LAST));
                assertEquals(40.0, r.readAt("A", 3, 1).values()[0]);
                assertEquals(size, r.metrics().bytesRead());
                r.releasePrefetch();
                assertEquals(40.0, r.readAt("A", 3, 1).values()[0]);
                assertTrue(r.metrics().bytesRead() > size);
            }
        }
    }

    @Test void forkKeepsTheIndexAcrossAppendsAndOwnsItsChannel() throws Exception {
        try (var w = ColumnWriter.create(path, ordered, 3)) {
            w.append("A", new Vector(new long[]{1,2,2,3}), Vector.doubles(10,20,30,40));
            w.commit();
            try (var source = new ColumnReader(path, 0)) {
                w.append("A", new Vector(new long[]{4}), Vector.doubles(50));
                w.commit();
                try (var other = source.fork(4096)) {
                    assertTrue(other.fitsFirstPage("A", 1));
                    assertFalse(other.fitsFirstPage("A", 2));
                    assertEquals(4, other.stats("A").rows());
                    assertEquals(-1, other.seek("A", 4, EXACT, FIRST));
                    assertEquals(40.0, other.readAt("A", 3, 1).values()[0]);
                    assertEquals(0, source.metrics().bytesRead());
                }
                assertEquals(10.0, source.readAt("A", 0, 1).values()[0]);
            }
        }
    }

    @Test void commitsTiesAndSnapshotIsolation() throws Exception {
        try (var w = ColumnWriter.create(path, ordered, 3)) {
            w.append("A",new Vector(new long[]{1,2,2,2}),Vector.doubles(10,20,30,40));
            w.append("empty",new Vector(new long[0]),Vector.doubles());
            w.commit();
            try (var old = new ColumnReader(path, 512)) {
                w.append("A",new Vector(new long[]{2,5}),Vector.doubles(50,60));
                w.flush();
                try (var still = new ColumnReader(path,0)) {
                    assertEquals(4,still.stats("A").rows());
                }
                w.commit();
                assertEquals(4,old.stats("A").rows());
            }
            w.append("ignored",new Vector(new long[]{1}),Vector.doubles(3.0));
        }
        try (var r = new ColumnReader(path,1024)) {
            assertEquals(Set.of("A","empty"),r.keys());
            assertEquals(0,r.stats("empty").rows());
            assertEquals(-1,r.seek("A",3,EXACT,FIRST));
            assertEquals(-1,r.seek("A",0,FLOOR,FIRST));
            assertEquals(-1,r.seek("A",6,CEILING,LAST));
            assertEquals(1,r.seek("A",2,EXACT,FIRST));
            assertEquals(4,r.seek("A",2,EXACT,LAST));
            assertEquals(4,r.seek("A",2,CEILING,LAST));
            assertEquals(1,r.seek("A",4,FLOOR,FIRST));
            var rows = r.lookupMany(new String[]{"A","empty","miss","A"},3,FLOOR,LAST,1);
            assertEquals(50.0,rows[0].values()[0]);
            assertNull(rows[1]); assertNull(rows[2]); assertEquals(4,rows[3].index());
            var seen = new ArrayList<Double>();
            r.range("A",2,2,(base,lo,hi,v) -> {
                for (int i=lo;i<hi;i++) seen.add((Double)v[0].value(ordered.fields().get(1),i));
                return true;
            },1);
            assertEquals(List.of(20.,30.,40.,50.),seen);
            assertTrue(r.metrics().cacheBytes()<=1024);
            r.verify();
        }
    }

    @Test void bitwiseAndDecimalRoundTrip() throws Exception {
        var s = new Schema(List.of(new Schema.Field("value",FLOAT64,false,0),
                new Schema.Field("name",UTF8,true,1),new Schema.Field("q",DECIMAL128,false,2,38,2)), -1,3);
        long[] raw = {0L, Long.MIN_VALUE,0x7ff8000000000042L,Double.doubleToRawLongBits(1.1)};
        try (var w = ColumnWriter.create(path,s,1)) {
            w.append("∆",new Vector(raw),
                    new Vector(new long[]{0,1,1,1},null,new String[]{"中文",""},new byte[]{1,0,1,1}),
                    new Vector(new long[]{-1,0,-1,1},new long[]{0,1,-1,-1},null,null));
            w.commit();
        }
        try (var r = new ColumnReader(path,0)) {
            r.verify();
            assertArrayEquals(Arrays.copyOf(raw,3),r.readPage("∆",0,0)[0].words());
            assertEquals("中文",r.readAt("∆",0,1).values()[0]);
            assertNull(r.readAt("∆",1,1).values()[0]);
            assertEquals("",r.readAt("∆",2,1).values()[0]);
            assertEquals(new BigDecimal("184467440737095516.15"),r.readAt("∆",0,2).values()[0]);
            assertEquals(new BigDecimal("-0.01"),r.readAt("∆",2,2).values()[0]);
        }
    }

    @Test void arbitraryBitsAndParallelReads() throws Exception {
        long[] data = new Random(15).longs(3000).toArray();
        long[] key = java.util.stream.LongStream.range(0,3000).map(x->x/3).toArray();
        data[1] = Long.MAX_VALUE; data[2] = Long.MIN_VALUE;
        var schema = new Schema(ordered.fields(),0,113);
        try (var w = ColumnWriter.create(path,schema,4)) {
            w.append("x",new Vector(key),new Vector(data));
            w.commit();
        }
        try (var r = new ColumnReader(path,16384); var pool=Executors.newFixedThreadPool(4)) {
            var jobs = new ArrayList<Future<?>>();
            for (int lane=0;lane<4;lane++) jobs.add(pool.submit(() -> {
                for (int j=999; j>=0; j--) {
                    var row = r.lookupMany(new String[]{"x"},j,EXACT,FIRST,1)[0];
                    assertEquals(j*3,row.index());
                    assertEquals(data[j*3],Double.doubleToRawLongBits((Double)row.values()[0]));
                }
                return null;
            }));
            for (var job : jobs) job.get();
            assertTrue(r.metrics().cacheBytes() <= 16384);
        }
        Files.delete(path);
    }

    @Test void recoveryLockAndValidation() throws Exception {
        long end;
        try (var w = ColumnWriter.create(path, ordered, 2)) {
            assertThrows(java.nio.channels.OverlappingFileLockException.class, () -> ColumnWriter.openAppend(path,2));
            w.append("A",new Vector(new long[]{1}),Vector.doubles(1));
            end=w.commit();
        }
        Files.write(path,new byte[123],StandardOpenOption.APPEND);
        try (var w = ColumnWriter.openAppend(path,2)) {
            assertEquals(end,Files.size(path));
            assertThrows(IllegalArgumentException.class,()->w.append("A",new Vector(new long[]{0}),Vector.doubles(2)));
            assertThrows(IllegalArgumentException.class,()->w.append("A",new Vector(new long[]{2}),Vector.doubles()));
            w.append("A",new Vector(new long[]{3}),Vector.doubles(2));
            w.commit();
        }
        try (var r = new ColumnReader(path,0)) {assertEquals(2,r.stats("A").rows());}
        assertThrows(FileAlreadyExistsException.class,()->ColumnWriter.create(path, ordered, 1));
    }

    @Test void projectedPagesDoNotExposeCache() throws Exception {
        var schema = new Schema(List.of(new Schema.Field("sequence",INT32,false,0),
                new Schema.Field("name",UTF8,true,1)),0,8);
        try (var w = ColumnWriter.create(path,schema,2)) {
            w.append("key",new Vector(new long[]{1,3}),
                    new Vector(new long[]{0,0},null,new String[]{"alpha"},new byte[]{1,0}));
            w.commit();
        }
        try (var r = new ColumnReader(path,4096)) {
            var v = r.readPage("key",0,1)[0];
            assertEquals(1,r.metrics().frames());
            v.words()[0] = Long.MAX_VALUE;
            v.dictionary()[0] = "bad";
            v.valid()[1] = 1;
            assertEquals("alpha",r.readAt("key",0,1).values()[0]);
            assertNull(r.readAt("key",1,1).values()[0]);
            assertEquals(2,r.metrics().hits());
            assertEquals(1,r.metrics().frames());
        }
    }

    @Test void allBoundsAgainstLinearReference() throws Exception {
        var random = new Random(72);
        long[] a = random.longs(90,-10,11).sorted().toArray();
        a[0] = Long.MIN_VALUE;
        a[a.length-1] = Long.MAX_VALUE;
        try (var w = ColumnWriter.create(path,ordered,2)) {
            for (int i=0;i<a.length;i+=9) {
                w.append("key",new Vector(Arrays.copyOfRange(a,i,i+9)),Vector.doubles(new double[9]));
                w.commit();
            }
        }
        try (var r = new ColumnReader(path,8192)) {
            r.verify();
            for (long target : java.util.stream.LongStream.concat(
                    java.util.stream.LongStream.range(-15,16),
                    java.util.stream.LongStream.of(Long.MIN_VALUE,Long.MAX_VALUE)).toArray()) {
                for (var kind : ColumnReader.Match.values()) for (var tie : ColumnReader.Tie.values()) {
                    int best = -1;
                    for (int i=0;i<a.length;i++) {
                        if (kind == EXACT && a[i]!=target || kind == CEILING && a[i]<target || kind == FLOOR && a[i]>target)
                            continue;
                        if (best<0 || kind == FLOOR && a[i]>a[best] || tie == LAST && a[i]==a[best]) best = i;
                    }
                    assertEquals(best,r.seek("key",target,kind,tie));
                }
            }
            int[] count = new int[1];
            r.range("key", Long.MIN_VALUE, Long.MAX_VALUE, (base,from,to,v) -> {
                count[0]+=to-from;
                return false;
            });
            assertEquals(2,count[0]);
        }
    }

    @Test void invalidValuesDoNotPublish() throws Exception {
        var s = new Schema(List.of(new Schema.Field("small",INT16,false,0),
                new Schema.Field("flag",BOOLEAN,true,0)),0,4);
        try (var w = ColumnWriter.create(path,s,1)) {
            var one = new Vector(new long[]{1});
            assertThrows(IllegalArgumentException.class,()->w.append("x",new Vector(new long[]{32768}),one));
            assertThrows(IllegalArgumentException.class,()->w.append("x",one,new Vector(new long[]{-1})));
            assertThrows(IllegalArgumentException.class,()->w.append("x",one,new Vector(new long[]{0},null,null,new byte[]{2})));
            assertThrows(IllegalArgumentException.class,()->w.append("x",new Vector(new long[]{0},null,null,new byte[]{0}),one));
            w.append("y",one,one);
            w.commit();
        }
        try (var r = new ColumnReader(path,0)) {
            assertEquals(Set.of("y"),r.keys());
            assertEquals(true,r.readAt("y",0,1).values()[0]);
        }
    }

    @Test void rejectTruncationAndDamage() throws Exception {
        try (var w = ColumnWriter.create(path, ordered, 2)) {
            w.append("A",new Vector(new long[]{1,2}),Vector.doubles(2,3));
            w.commit();
        }
        byte[] good = Files.readAllBytes(path);
        int first = 16 + java.nio.ByteBuffer.wrap(good).getInt(8) + Format.POINTER;
        for (int pos : new int[]{0,20,first-2,first,good.length-1}) {
            byte[] bad = good.clone();
            bad[pos] ^= 8;
            Files.write(path,bad);
            assertThrows(IOException.class,()->{try (var r = new ColumnReader(path,0)) {r.verify();}});
        }
        Files.write(path,Arrays.copyOf(good,good.length-1));
        assertThrows(IOException.class,()->new ColumnReader(path,0));
    }
}
