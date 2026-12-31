import io.cornucopia.storage.ColumnWriter;
import io.cornucopia.storage.Schema;
import io.cornucopia.storage.Vector;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

class LocalDataset {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("请传入 extensions 目录路径");
        var day = LocalDate.of(2026, 12, 25);
        var dir = Path.of(args[0], "demo_flow", "trade_date=" + day);
        var file = Files.createDirectories(dir).resolve("data.cst");
        var schema = new Schema(List.of(
            new Schema.Field("ts", Schema.Type.TIMESTAMP_NS, false, 0),
            new Schema.Field("net_cents", Schema.Type.INT64, false, 1)
        ), 0, 512);

        // 保留策略时钟的时分秒。UTC 仅用于编码无时区的本地时间。
        long first = day.atTime(9, 30, 3).toEpochSecond(ZoneOffset.UTC) * 1_000_000_000L;
        try (var writer = ColumnWriter.create(file, schema, 6)) {
            writer.append("USHA600000", new Vector(new long[]{first, first + 3_000_000_000L}),
                new Vector(new long[]{1200, -350}));
            writer.commit();
        }
        System.out.println(file.toAbsolutePath());
    }
}
