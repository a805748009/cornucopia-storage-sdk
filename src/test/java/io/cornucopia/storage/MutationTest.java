package io.cornucopia.storage;

import static io.cornucopia.storage.Schema.Type.*;
import static io.cornucopia.storage.ColumnReader.Match.*;
import static io.cornucopia.storage.ColumnReader.Tie.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.nio.channels.OverlappingFileLockException;
import java.io.*;
import java.util.*;

class MutationTest {
    @TempDir Path dir;
    Path file;
    final Schema schema = new Schema(List.of(new Schema.Field("k",INT64,false,0),
            new Schema.Field("v",INT64,false,1)),0,3);
    @BeforeEach void setUp() { file = dir.resolve("test.cst"); }
    static Vector v(long... data) { return new Vector(data); }

    @Test void replaceTiesFillGapsDeleteAndCompact() throws Exception {
        try(var w = ColumnWriter.create(file,schema,2)) {
            w.append("a",v(1,2,2,2,2,4,7),v(1,2,3,4,5,6,7));
            w.append("b",v(9),v(9));
            w.commit();
            assertEquals(4,w.replaceRange("a",2,2,v(2,2),v(11,12)));
            assertEquals(0,w.replaceRange("a",3,3,v(3),v(13)));
            assertEquals(1,w.deleteRange("a",4,6));
            assertEquals(0,w.deleteRange("a",5,5));
            w.append("a",v(8),v(88));
            assertTrue(w.deleteKey("b"));
            assertFalse(w.deleteKey("b"));
            assertThrows(OverlappingFileLockException.class,()->ColumnWriter.compact(file));
            w.commit();
        }
        StorageStats stats;
        try(var original = new ColumnReader(file,4096)) {
            assertEquals(List.of(1L,11L,12L,13L,7L,88L),values(original,"a"));
            assertEquals(Set.of("a"),original.keys());
            assertEquals(1,original.seek("a",2,EXACT,FIRST));
            assertEquals(2,original.seek("a",2,EXACT,LAST));
            stats = original.storageStats();
            assertTrue(stats.obsoleteDataBytes()>0);
            assertEquals(stats.committedBytes(),stats.metadataBytes()+stats.liveDataBytes()+stats.obsoleteDataBytes());
            original.verify();
        }
        var compacted = ColumnWriter.compact(file);
        assertTrue(compacted.committedBytes()<stats.committedBytes());
        assertEquals(0,compacted.obsoleteDataBytes());
        assertEquals(stats.liveDataBytes(),compacted.liveDataBytes());
        try(var r = new ColumnReader(file,0)) {
            assertEquals(compacted,r.storageStats());
            assertEquals(List.of(1L,11L,12L,13L,7L,88L),values(r,"a"));
            r.verify();
        }
    }

    static List<Long> values(ColumnReader r,String key) throws IOException {
        var result = new ArrayList<Long>();
        for (int i=0;i<r.stats(key).pages();i++)
            for (long v:r.readPage(key,i,1)[0].words()) result.add(v);
        return result;
    }

    @Test void missingKeysAtomicAbortAndBounds() throws Exception {
        try (var w=ColumnWriter.create(file,schema,2)) {
            w.replaceKey("new",v(1,4),v(10,40));
            assertEquals(0,w.replaceRange("new",Long.MIN_VALUE,0,v(Long.MIN_VALUE),v(2)));
            w.commit();
        }
        try(var old=new ColumnReader(file,1000);var w=ColumnWriter.openAppend(file,2)) {
            assertThrows(NoSuchElementException.class,()->w.deleteRange("absent",1,2));
            assertThrows(IllegalArgumentException.class,()->w.replaceRange("new",1,2,v(3),v(1)));
            assertThrows(IllegalArgumentException.class,()->w.replaceRange("new",3,2,v(),v()));
            assertThrows(IllegalArgumentException.class,()->w.replaceKey("new",v(2,1),v(1,2)));
            w.replaceKey("new",v(2),v(100));
            w.append("new",v(Long.MAX_VALUE),v(101));
            w.flush();
            try(var r=new ColumnReader(file,0)) {assertEquals(List.of(2L,10L,40L),values(r,"new"));}
            w.commit();
            assertEquals(List.of(2L,10L,40L),values(old,"new"));
            w.deleteKey("new");
        }
        try(var r=new ColumnReader(file,0)) {assertEquals(List.of(100L,101L),values(r,"new"));}
        try(var w=ColumnWriter.openAppend(file,2)) {
            assertEquals(2,w.deleteRange("new",Long.MIN_VALUE,Long.MAX_VALUE));
            w.commit();
        }
        assertEquals(1,ColumnWriter.compact(file).keys());
        try(var w=ColumnWriter.openAppend(file,2)) {
            assertEquals(0,w.replaceRange("new",1,2,v(2),v(2)));
            assertTrue(w.deleteKey("new"));
            w.commit();
        }
        assertEquals(0,ColumnWriter.compact(file).keys());
    }

    @Test void dictionaryDecimalAndNullsSurviveJoining() throws Exception {
        var s = new Schema(List.of(new Schema.Field("k",INT64,false,0),new Schema.Field("s",UTF8,true,1),
            new Schema.Field("d",DECIMAL128,true,1,30,2)),0,2);
        try(var w=ColumnWriter.create(file,s,3)) {
            w.append("x",v(0,1,2,3),new Vector(new long[]{0,1,2,2},null,new String[]{"A","B","C"},null),
                    new Vector(new long[]{1,2,3,4},new long[]{1,0,0,2},null,null));
            w.commit();
            w.replaceRange("x",1,2,v(1,2),new Vector(new long[]{0,0},null,new String[]{"Z"},new byte[]{0,1}),
                    new Vector(new long[]{9,10},new long[]{0,0},null,new byte[]{1,0}));
            w.commit();
        }
        ColumnWriter.compact(file);
        try(var r=new ColumnReader(file,0)) {
            r.verify();
            assertEquals("A",r.readAt("x",0,1).values()[0]);
            assertNull(r.readAt("x",1,1).values()[0]);
            assertEquals("Z",r.readAt("x",2,1).values()[0]);
            assertEquals("C",r.readAt("x",3,1).values()[0]);
            assertNull(r.readAt("x",2,2).values()[0]);
            assertArrayEquals(new long[]{0,2},r.readPage("x",1,2)[0].upper());
        }
    }

    @Test void maintenanceGuardAndReaderSnapshots() throws Exception {
        try(var w=ColumnWriter.create(file,schema,1)) {
            w.append("a",v(1),v(1));
            w.commit();
        }
        Path marker=Compactor.staging(file);
        Files.writeString(marker,"interrupted copy");
        assertThrows(IOException.class,()->ColumnWriter.openAppend(file,2));
        assertThrows(IOException.class,()->ColumnWriter.compact(file));
        assertEquals("interrupted copy",Files.readString(marker));
        Files.delete(marker);
        try(var reader=new ColumnReader(file,0)) {
            try(var w=ColumnWriter.openAppend(file,2)) {
                w.replaceRange("a",1,1,v(1),v(2));
                w.commit();
            }
            assertEquals(List.of(1L),values(reader,"a"));
            var bytes=Files.readAllBytes(file);
            try { ColumnWriter.compact(file); }
            catch(IOException failure) {
                assertInstanceOf(AccessDeniedException.class,failure.getCause());
                assertArrayEquals(bytes,Files.readAllBytes(file));
            }
            assertFalse(Files.exists(marker));
            assertEquals(List.of(1L),values(reader,"a"));
        }
        ColumnWriter.compact(file);
        try(var reader=new ColumnReader(file,0)) {assertEquals(List.of(2L),values(reader,"a"));}
    }

    @Test void unorderedReplacement() throws Exception {
        var s=new Schema(schema.fields(),-1,3);
        try(var w=ColumnWriter.create(file,s,1)) {
            w.append("x",v(8,3),v(1,2));
            assertThrows(IllegalStateException.class,()->w.deleteRange("x",1,2));
            w.replaceKey("x",v(3,0,2),v(9,10,11));
            w.commit();
        }
        try(var r=new ColumnReader(file,0)) {assertEquals(List.of(9L,10L,11L),values(r,"x"));}
    }

    @Test void mixedRangesAgainstIndependentModel() throws Exception {
        var rng=new Random(443);
        var ref=new TreeMap<Long,List<Long>>();
        try(var w=ColumnWriter.create(file,schema,1)) {
            w.append("k",v(),v());
            w.commit();
        }
        for(int step=0;step<32;step++) {
            try(var w=ColumnWriter.openAppend(file,2)) {
                for(int i=0;i<32;i++) {
                    long low=rng.nextInt(61)-30, high=low+rng.nextInt(12);
                    var removed=ref.subMap(low,true,high,true);
                    long count=removed.values().stream().mapToInt(List::size).sum();
                    removed.clear();
                    if(rng.nextInt(4)==0) {
                        assertEquals(count,w.deleteRange("k",low,high));
                    } else {
                        long[] keys=rng.longs(rng.nextInt(11),low,high+1).sorted().toArray();
                        long[] data=rng.longs(keys.length).toArray();
                        for(int j=0;j<keys.length;j++)
                            ref.computeIfAbsent(keys[j],ignored->new ArrayList<>()).add(data[j]);
                        assertEquals(count,w.replaceRange("k",low,high,v(keys),v(data)));
                    }
                }
                w.commit();
            }
            if(step%7==6) ColumnWriter.compact(file);
            try(var r=new ColumnReader(file,0)) {
                r.verify();
                var expected=ref.values().stream().flatMap(List::stream).toList();
                assertEquals(expected,values(r,"k"));
                long base=0;
                for(var entry:ref.entrySet()) {
                    assertEquals(base,r.seek("k",entry.getKey(),EXACT,FIRST));
                    base+=entry.getValue().size();
                    assertEquals(base-1,r.seek("k",entry.getKey(),EXACT,LAST));
                }
            }
        }
    }

    @Test void repeatedBackfillsAvoidPageGrowth() throws Exception {
        var def = new Schema(schema.fields(),0,8);
        long[] seq = java.util.stream.LongStream.range(0,32).toArray();
        var gap = v(Arrays.copyOfRange(seq,7,18));
        try(var w=ColumnWriter.create(file,def,2)) {
            w.append("x",v(seq),v(seq));
            for(int i=0;i<100;i++) {
                assertEquals(11,w.deleteRange("x",7,17));
                assertEquals(0,w.replaceRange("x",7,17,gap,gap));
            }
            w.commit();
        }
        try(var r=new ColumnReader(file,0)) {
            r.verify();
            assertEquals(4,r.stats("x").pages());
            assertEquals(Arrays.stream(seq).boxed().toList(),values(r,"x"));
        }
    }

    @Test void compactFailureKeepsOriginal() throws Exception {
        try(var w=ColumnWriter.create(file,schema,2)) {
            w.append("x",v(1),v(2));
            w.commit();
        }
        byte[] data = Files.readAllBytes(file);
        data[16+java.nio.ByteBuffer.wrap(data).getInt(8)+Format.POINTER] ^= 8;
        Files.write(file,data);
        assertThrows(IOException.class,()->ColumnWriter.compact(file));
        assertArrayEquals(data,Files.readAllBytes(file));
        try(var files=Files.list(dir)) { assertEquals(1,files.count()); }
    }
}
