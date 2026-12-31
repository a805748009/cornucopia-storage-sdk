package io.cornucopia.storage;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.nio.file.attribute.PosixFileAttributeView;
import static io.cornucopia.storage.Format.*;

/** Produces an append-only image. A failed copy never overwrites the active path. */
final class Compactor {
    private final FileChannel source, target;
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final DataOutputStream index = new DataOutputStream(bytes);
    private long start, pos;

    private Compactor(FileChannel source, FileChannel target, Schema schema) throws IOException {
        this.source = source;
        this.target = target;
        start = header(target,schema);
        pos = start+POINTER;
    }

    // Reserve a deterministic sibling under the writer lock. While it exists new writers refuse to
    // open the source, including during the short Windows close-before-rename interval.
    static Path staging(Path path) {
        return path.resolveSibling(path.getFileName()+".compacting");
    }

    static StorageStats run(Path path) throws IOException {
        if (Files.isSymbolicLink(path)) throw new IOException("compact the original file, not a link");
        path = path.toRealPath();
        Path tmp = staging(path);
        boolean owned = false;
        try {
            StorageStats after;
            try (var src = ColumnWriter.lock(path,false)) {
                var state = Format.open(src);
                var before = state.stats();
                if (before.commits()==0 && state.end()==src.size()) return before;
                try (var dst = FileChannel.open(tmp,StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.READ,StandardOpenOption.WRITE)) {
                    owned = true;
                    var copy = new Compactor(src,dst,state.schema());
                    for (var entry : state.keys().entrySet()) copy.key(entry.getKey(),entry.getValue());
                    copy.flush();
                    dst.force(true);
                    var result = Format.open(dst);
                    after = result.stats();
                    if (result.end()!=dst.size() || after.obsoleteDataBytes()!=0 || after.rows()!=before.rows()
                            || after.pages()!=before.pages() || after.liveDataBytes()!=before.liveDataBytes()
                            || !state.keys().keySet().equals(result.keys().keySet()))
                        throw new IOException("invalid compacted image");
                }
                if (Files.getFileAttributeView(path, PosixFileAttributeView.class)!=null)
                    Files.setPosixFilePermissions(tmp,Files.getPosixFilePermissions(path));
            }
            try {
                Files.move(tmp,path,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
            } catch (AccessDeniedException busy) {
                throw new IOException("Cannot publish compacted file. Close all readers and check permissions.",busy);
            }
            owned = false;
            return after;
        } finally {
            if (owned) Files.deleteIfExists(tmp);
        }
    }

    private void key(String key, Series series) throws IOException {
        var pages = series.pages;
        int first=0;
        do {
            // Bound each rebuilt index even when a single key has millions of pages.
            if (bytes.size() > LIMIT/2) flush();
            int count = Math.min(8192,pages.size()-first);
            if (count>0) count = Math.min(count,(LIMIT/4)/(20+12*pages.get(first).frames().length));
            index.writeUTF(key);
            index.writeInt(count);
            for (int i=0; i<count; i++) {
                Page page = pages.get(first+i);
                index.writeInt(page.count());
                index.writeLong(page.min());
                index.writeLong(page.max());
                for (Frame frame : page.frames()) {
                    byte[] raw = read(source,frame.offset(),frame.stored());
                    if (crc(raw)!=frame.crc()) throw new IOException("damaged frame at "+frame.offset());
                    write(target,ByteBuffer.wrap(raw),pos);
                    pos += raw.length;
                    ColumnWriter.frameInfo(index,frame);
                }
            }
            first += count;
        } while (first < pages.size());
    }

    private void flush() throws IOException {
        if (bytes.size()==0) return;
        start = Format.commit(target,start,pos,bytes.toByteArray());
        pos = start + POINTER;
        bytes.reset();
    }
}
