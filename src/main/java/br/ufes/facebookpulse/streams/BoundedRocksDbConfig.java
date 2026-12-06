package br.ufes.facebookpulse.streams;

import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.rocksdb.*;
import java.util.Map;

/** Shared per JVM: adding partitions must not allocate an unbounded cache per store. */
public final class BoundedRocksDbConfig implements RocksDBConfigSetter {
    private static final Cache CACHE = new LRUCache(32 * 1024 * 1024L);
    private static final WriteBufferManager BUFFERS = new WriteBufferManager(16 * 1024 * 1024L, CACHE);
    @Override public void setConfig(String name, Options options, Map<String, Object> configs) {
        var table = (BlockBasedTableConfig) options.tableFormatConfig();
        table.setBlockCache(CACHE).setCacheIndexAndFilterBlocks(true);
        options.setTableFormatConfig(table).setWriteBufferManager(BUFFERS)
                .setWriteBufferSize(4 * 1024 * 1024L).setMaxWriteBufferNumber(2);
    }
    // Resources are shared by all stores for the lifetime of this JVM.
    @Override public void close(String name, Options options) { }
}
