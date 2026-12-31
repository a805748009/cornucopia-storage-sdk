package io.cornucopia.storage;

/**
 * Committed logical bytes = live compressed data + obsolete compressed data + metadata.
 * Metadata includes the header, all commit pointers and all compressed indexes.
 * Actual space reclaimed also depends on the size of the rebuilt index and filesystem allocation.
 */
public record StorageStats(long committedBytes, long liveDataBytes, long obsoleteDataBytes,
                           long metadataBytes, long commits, int keys, long pages, long rows) {
    public double obsoleteRatio() { return (double) obsoleteDataBytes / committedBytes; }
}
