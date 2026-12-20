// Created: 2026-12-21 04:21
package kau.cc.monitor;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import org.rocksdb.AbstractEventListener;
import org.rocksdb.CompactionJobInfo;
import org.rocksdb.FlushJobInfo;
import org.rocksdb.LevelMetaData;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Statistics;
import org.rocksdb.TickerType;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * RocksDB 저장소.
 * 온도 키: R01_PC03_CPU_1734651234567 -> 62.37
 * 경고 키: ALERT_R01_PC03_GPU_1734651299000 -> {"type":"START","temp":76.82,"tasks":2}
 */
@Component
public class Store {
    private static final Logger log = LoggerFactory.getLogger(Store.class);
    private static final String ALERT = "ALERT_";
    private static final long MB = 1024 * 1024;

    public record Reading(String rack, String pc, long ts, double cpu, double gpu, double mem, int tasks) {}

    public record Temp(long ts, double temp) {}

    public record AlertValue(String type, double temp, int tasks) {}

    public record Alert(String rack, String pc, String device, long ts, String type, double temp, int tasks) {}

    private final Path dir;
    private final long memtableKb;
    private final ObjectMapper json;
    private final AlertJudge judge = new AlertJudge();

    private final AtomicLong tempWrites = new AtomicLong();
    private final AtomicLong alertWrites = new AtomicLong();
    private final AtomicLong flushes = new AtomicLong();
    private final AtomicLong compactions = new AtomicLong();
    private final Map<String, AtomicLong> compactionsByLevel = new ConcurrentHashMap<>();

    private final AbstractEventListener listener;
    private final Statistics statistics;
    private final Options options;
    private final WriteOptions writeOptions;
    private final RocksDB db;

    Store(@Value("${monitor.db-path}") String path, @Value("${monitor.memtable-kb}") long memtableKb,
          ObjectMapper json) throws RocksDBException, IOException {
        RocksDB.loadLibrary();
        this.dir = Files.createDirectories(Path.of(path));
        this.json = json;
        this.memtableKb = memtableKb;
        listener = countingListener();
        statistics = new Statistics();
        options = new Options()
                .setCreateIfMissing(true)
                .setStatistics(statistics)
                .setListeners(List.of(listener))
                // 10분 실험에서 flush와 compaction이 보이도록 기본값보다 줄인다 (SPEC 7.1)
                .setWriteBufferSize(memtableKb * 1024)      // memtable, 기본 64MB. 실험 변수
                .setMaxBytesForLevelBase(4 * MB)            // L1 목표 크기, 기본 256MB
                .setTargetFileSizeBase(MB)                  // SST 목표 크기, 기본 64MB
                .setLevelCompactionDynamicLevelBytes(false) // L0 -> L1 -> L2 순서로 내려가게 한다
                .setLevel0FileNumCompactionTrigger(4);      // 기본값과 같음
        writeOptions = new WriteOptions();
        db = RocksDB.open(options, path);
        for (Alert a : alerts(null, null)) { // 장치별로 시간순이므로 마지막 기록이 현재 상태가 된다
            judge.restore(sensor(a.rack(), a.pc(), a.device()), a.type().equals("START"), a.ts());
        }
        log.info("RocksDB 열림: {}, memtable {}KB", path, memtableKb);
    }

    /** flush와 compaction이 끝날 때마다 RocksDB가 불러 주는 리스너. */
    private AbstractEventListener countingListener() {
        return new AbstractEventListener() {
            @Override
            public void onFlushCompleted(RocksDB db, FlushJobInfo info) {
                flushes.incrementAndGet();
            }

            @Override
            public void onCompactionCompleted(RocksDB db, CompactionJobInfo info) {
                compactions.incrementAndGet();
                String levels = "L" + info.baseInputLevel() + "->L" + info.outputLevel();
                compactionsByLevel.computeIfAbsent(levels, k -> new AtomicLong()).incrementAndGet();
            }
        };
    }

    @PreDestroy
    void close() {
        db.close();
        writeOptions.close();
        options.close();
        statistics.close();
        listener.close();
    }

    /** 서버 1대의 온도 3건과, 상태가 바뀐 경우 경고를 한 번에 쓴다. */
    void save(Reading r) throws RocksDBException, JsonProcessingException {
        Map<String, Double> temps = new LinkedHashMap<>();
        temps.put("CPU", r.cpu());
        temps.put("GPU", r.gpu());
        temps.put("MEM", r.mem());
        int alerts = 0;
        try (WriteBatch batch = new WriteBatch()) {
            for (var entry : temps.entrySet()) {
                String device = entry.getKey();
                double temp = entry.getValue();
                String sensor = sensor(r.rack(), r.pc(), device);
                batch.put(key(sensor, r.ts()), String.format(Locale.ROOT, "%.2f", temp).getBytes(UTF_8));
                String change = judge.judge(sensor, device, r.ts(), temp);
                if (change != null) {
                    batch.put(key(ALERT + sensor, r.ts()),
                            json.writeValueAsBytes(new AlertValue(change, temp, r.tasks())));
                    alerts++;
                    log.info("경고 {} {} {}도 (태스크 {}개)", change, sensor, temp, r.tasks());
                }
            }
            db.write(writeOptions, batch);
        }
        tempWrites.addAndGet(temps.size());
        alertWrites.addAndGet(alerts);
    }

    /** 한 장치의 [from, to] 구간을 범위 조회한다. */
    List<Temp> temps(String rack, String pc, String device, long from, long to) {
        String prefix = sensor(rack, pc, device) + "_";
        List<Temp> result = new ArrayList<>();
        scan(prefix, prefix + millis(from), prefix + millis(to), (key, value) ->
                result.add(new Temp(Long.parseLong(key.substring(prefix.length())),
                        Double.parseDouble(new String(value, UTF_8)))));
        return result;
    }

    /** 경고만 prefix scan으로 조회한다. rack과 pc는 생략할 수 있다. */
    List<Alert> alerts(String rack, String pc) {
        String prefix = ALERT + (rack == null ? "" : rack + "_") + (pc == null ? "" : pc + "_");
        List<Alert> result = new ArrayList<>();
        scan(prefix, prefix, null, (key, value) -> {
            String[] p = key.split("_"); // ALERT, 랙, PC, 장치, 밀리초
            try {
                AlertValue v = json.readValue(value, AlertValue.class);
                result.add(new Alert(p[1], p[2], p[3], Long.parseLong(p[4]), v.type(), v.temp(), v.tasks()));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        return result;
    }

    /** start부터 정렬된 순서로 읽다가 prefix나 end를 벗어나면 멈춘다. */
    private void scan(String prefix, String start, String end, BiConsumer<String, byte[]> action) {
        try (RocksIterator it = db.newIterator()) {
            for (it.seek(start.getBytes(UTF_8)); it.isValid(); it.next()) {
                String key = new String(it.key(), UTF_8);
                if (!key.startsWith(prefix) || (end != null && key.compareTo(end) > 0)) {
                    break;
                }
                action.accept(key, it.value());
            }
            it.status(); // 읽는 중 오류가 있었다면 예외가 난다
        } catch (RocksDBException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 측정 스크립트가 쓰는 값 (SPEC 7.2). 쓰기·flush·compaction은 monitor를 시작한 뒤의 누적값이다. */
    Map<String, Object> stats() throws IOException {
        List<Map<String, Object>> levels = new ArrayList<>();
        int sstFiles = 0;
        long sstBytes = 0;
        for (LevelMetaData level : db.getColumnFamilyMetaData().levels()) {
            int files = level.files().size();
            sstFiles += files;
            sstBytes += level.size();
            levels.add(Map.of("level", level.level(), "files", files, "bytes", level.size()));
        }
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("memtableKb", memtableKb);
        s.put("tempWrites", tempWrites.get());
        s.put("alertWrites", alertWrites.get());
        s.put("sstFiles", sstFiles);
        s.put("sstBytes", sstBytes);
        s.put("levels", levels);
        s.put("flushes", flushes.get());
        s.put("compactions", compactions.get());
        s.put("compactionsByLevel", new TreeMap<>(compactionsByLevel));
        s.put("flushWriteBytes", statistics.getTickerCount(TickerType.FLUSH_WRITE_BYTES));
        s.put("compactReadBytes", statistics.getTickerCount(TickerType.COMPACT_READ_BYTES));
        s.put("compactWriteBytes", statistics.getTickerCount(TickerType.COMPACT_WRITE_BYTES));
        s.put("dbDirBytes", dirBytes());
        return s;
    }

    private long dirBytes() throws IOException {
        long total = 0;
        try (var files = Files.list(dir)) {
            for (Path file : (Iterable<Path>) files::iterator) {
                try {
                    total += Files.size(file);
                } catch (NoSuchFileException e) {
                    // compaction이 방금 지운 파일
                }
            }
        }
        return total;
    }

    private static String sensor(String rack, String pc, String device) {
        return rack + "_" + pc + "_" + device;
    }

    private static byte[] key(String prefix, long ts) {
        return (prefix + "_" + millis(ts)).getBytes(UTF_8);
    }

    /** 13자리로 맞춰 사전순과 시간순이 같게 한다. */
    private static String millis(long ts) {
        return String.format(Locale.ROOT, "%013d", ts);
    }
}
