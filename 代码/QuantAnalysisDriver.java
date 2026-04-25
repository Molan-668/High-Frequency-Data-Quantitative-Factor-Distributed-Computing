import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

// 驱动类，负责配置和运行 MapReduce 任务
// Driver class to configure and run MapReduce jobs
public class QuantAnalysisDriver extends Configured implements Tool {

    // ================= JOB 1: 按股票分组计算因子 =================
    // ================= JOB 1: Group by Stock & Calculate Factors =================

    // Mapper 1: 读取原始 CSV，解析并输出 (StockCode -> Snapshot)
    // Mapper 1: Reads raw CSV, parses data, outputs (StockCode -> Snapshot)
    public static class StockMapper extends Mapper<LongWritable, Text, Text, StockSnapshotWritable> {
        private StockSnapshotWritable snapshot = new StockSnapshotWritable();
        private Text stockKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            String[] items = line.split(","); // 按逗号分割 CSV

            // 基础校验：列数不足则跳过（防止空行或坏数据）
            // Basic validation: skip if columns are missing
            if (items.length < 37) return;

            try {
                // 1. 解析股票代码 (第5列, Index 4)，格式化为 6 位数字字符串
                // 1. Parse Stock Code (Index 4), format as 6-digit string
                long codeVal = Long.parseLong(items[4]);
                stockKey.set(String.format("%06d", codeVal));

                // 2. 解析时间戳 (第2列, Index 1)
                // 2. Parse Timestamp (Index 1)
                // 原始数据格式已经是 HHmmss (如 93000)，直接读取
                // Raw data is already HHmmss (e.g., 93000), read directly
                long rawTime = Long.parseLong(items[1]);
                long tradeTime = rawTime;

                // 过滤：丢弃 15:00:00 (150000) 之后的数据
                // Filter: Discard data after 15:00:00
                if (tradeTime > 150000) {
                    return;
                }

                snapshot.setTradeTime(tradeTime);

                // 3. 填充买卖总成交量 (Index 12, 13)
                // 3. Fill Total Bid/Ask Volumes
                snapshot.setTBidVol(Long.parseLong(items[12]));
                snapshot.setTAskVol(Long.parseLong(items[13]));

                // 4. 循环解析 5 档的量价数据 (从 Index 17 开始)
                // 4. Loop to parse 5 levels of price/volume data (Starting at Index 17)
                long[] bp = snapshot.getBp(); long[] bv = snapshot.getBv();
                long[] ap = snapshot.getAp(); long[] av = snapshot.getAv();
                int startIdx = 17;
                for (int i = 0; i < 5; i++) {
                    int base = startIdx + i * 4;
                    bp[i] = Long.parseLong(items[base]);     // 买价
                    bv[i] = Long.parseLong(items[base + 1]); // 买量
                    ap[i] = Long.parseLong(items[base + 2]); // 卖价
                    av[i] = Long.parseLong(items[base + 3]); // 卖量
                }

                // 输出键值对：Key=股票代码, Value=快照数据
                // Emit: Key=StockCode, Value=Snapshot
                context.write(stockKey, snapshot);
            } catch (Exception e) {
                // 捕获解析异常（如表头行），直接忽略
                // Catch parsing exceptions (e.g., header row), ignore
            }
        }
    }

    // Reducer 1: 接收同一股票的所有快照，按时间排序并计算因子
    // Reducer 1: Receives snapshots for a stock, sorts by time, calculates factors
    public static class StockReducer extends Reducer<Text, StockSnapshotWritable, LongWritable, FactorArrayWritable> {
        @Override
        protected void reduce(Text key, Iterable<StockSnapshotWritable> values, Context context) throws IOException, InterruptedException {
            List<StockSnapshotWritable> list = new ArrayList<>();
            // 必须进行深拷贝，因为 Iterable 中的对象引用是复用的
            // Must deep copy because Hadoop reuses object references in Iterable
            for (StockSnapshotWritable v : values) list.add(v.clone());

            // 按交易时间升序排序
            // Sort by trade time ascending
            list.sort(Comparator.comparingLong(StockSnapshotWritable::getTradeTime));

            // 遍历排序后的快照序列
            // Iterate through sorted snapshots
            for (int i = 0; i < list.size(); i++) {
                StockSnapshotWritable curr = list.get(i);
                // 获取前一笔快照（如果是第一笔则为 null）
                // Get previous snapshot (null if first)
                StockSnapshotWritable prev = (i > 0) ? list.get(i - 1) : null;

                // 调用工具类计算 20 个因子
                // Calculate 20 factors
                double[] factors = FactorCalculator.calculate(curr, prev);

                // 输出过滤：只输出 09:30:00 到 15:00:00 之间的结果
                // Output Filter: Only output results between 09:30:00 and 15:00:00
                long t = curr.getTradeTime();
                if (t >= 93000 && t <= 150000) {
                    // 输出：Key=时间, Value=因子数组
                    // Emit: Key=Time, Value=FactorArray
                    context.write(new LongWritable(t), new FactorArrayWritable(factors));
                }
            }
        }
    }

    // ================= JOB 2: 按时间求平均 =================
    // ================= JOB 2: Average by Time =================

    // Mapper 2: 恒等映射，将 Job 1 的输出透传给 Reducer 2
    // Mapper 2: Identity mapper, passes Job 1 output to Reducer 2
    public static class MarketMapper extends Mapper<LongWritable, FactorArrayWritable, LongWritable, FactorArrayWritable> {
        @Override
        protected void map(LongWritable key, FactorArrayWritable value, Context context) throws IOException, InterruptedException {
            context.write(key, value);
        }
    }

    // Reducer 2: 聚合同一时间的所有股票因子，计算平均值，并格式化输出 CSV
    // Reducer 2: Aggregates factors for the same time, averages them, formats output as CSV
    public static class MarketReducer extends Reducer<LongWritable, FactorArrayWritable, Text, Text> {

        // 在任务开始时（setup阶段）写入 CSV 表头
        // Write CSV header at the start (setup phase)
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            StringBuilder header = new StringBuilder();
            // 构造 alpha_1 到 alpha_20 的列名
            // Construct column names alpha_1 to alpha_20
            for (int i = 1; i <= 20; i++) {
                header.append("alpha_").append(i);
                if (i < 20) header.append(",");
            }
            // 写入第一行：tradeTime,alpha_1,...
            // Write first line
            context.write(new Text("tradeTime"), new Text(header.toString()));
        }

        @Override
        protected void reduce(LongWritable key, Iterable<FactorArrayWritable> values, Context context) throws IOException, InterruptedException {
            double[] sum = new double[20];
            int count = 0;

            // 累加同一时刻所有股票的因子值
            // Sum factors across all stocks for this timestamp
            for (FactorArrayWritable v : values) {
                double[] f = v.getFactors();
                for (int i = 0; i < 20; i++) {
                    // 仅累加有效数值（防止 NaN 或 Infinity）
                    // Sum only finite values
                    if (Double.isFinite(f[i])) sum[i] += f[i];
                }
                count++;
            }

            if (count > 0) {
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < 20; i++) {
                    // 计算平均值
                    // Calculate average
                    double avg = sum[i] / count;
                    // 将数值追加到字符串，使用 Java 默认格式（自动处理科学计数法）
                    // Append value, utilizing default Java formatting
                    sb.append(avg);
                    if (i < 19) sb.append(",");
                }

                // 格式化时间，补齐前导零 (例如 93000 -> "093000")
                // Format time string with leading zero
                String timeStr = String.format("%06d", key.get());

                // 输出最终结果行
                // Emit final CSV line
                context.write(new Text(timeStr), new Text(sb.toString()));
            }
        }
    }

    // ================= DRIVER 配置 =================
    // ================= DRIVER Configuration =================

    // 程序入口 main 方法
    // Main entry point
    public static void main(String[] args) throws Exception {
        // 检查参数数量
        // Check arguments
        if (args.length != 3) {
            System.err.println("Usage: QuantAnalysisDriver <input_date_folder> <temp_folder> <output_folder>");
            System.exit(-1);
        }
        // 运行 ToolRunner
        // Run via ToolRunner
        int res = ToolRunner.run(new Configuration(), new QuantAnalysisDriver(), args);
        System.exit(res);
    }

    // 配置任务细节
    // Configure job details
    @Override
    public int run(String[] args) throws Exception {
        Configuration conf = getConf();

        // 全局设置：MapReduce 输出文件的键值分隔符为逗号（默认为 Tab）
        // Global Setting: Set output separator to comma (default is Tab)
        conf.set("mapreduce.output.textoutputformat.separator", ",");

        // --- 配置 Job 1 (计算因子) ---
        // --- Configure Job 1 (Calculate Factors) ---
        Job job1 = Job.getInstance(conf, "Stage 1: Calc Factors");
        job1.setJarByClass(QuantAnalysisDriver.class);
        job1.setMapperClass(StockMapper.class);
        job1.setReducerClass(StockReducer.class);

        // Job 1 Map 输出类型
        // Job 1 Map Output Types
        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(StockSnapshotWritable.class);

        // Job 1 Reduce 输出类型
        // Job 1 Reduce Output Types
        job1.setOutputKeyClass(LongWritable.class);
        job1.setOutputValueClass(FactorArrayWritable.class);

        // Job 1 输出格式：二进制序列文件（高效中间存储）
        // Job 1 Output Format: SequenceFile (Efficient intermediate storage)
        job1.setOutputFormatClass(SequenceFileOutputFormat.class);

        // 设置输入输出路径，启用递归输入
        // Set paths and enable recursive input
        FileInputFormat.addInputPath(job1, new Path(args[0]));
        FileInputFormat.setInputDirRecursive(job1, true);
        FileOutputFormat.setOutputPath(job1, new Path(args[1]));

        // 等待 Job 1 完成
        // Wait for Job 1
        if (!job1.waitForCompletion(true)) return 1;

        // --- 配置 Job 2 (市场平均) ---
        // --- Configure Job 2 (Market Average) ---
        Job job2 = Job.getInstance(conf, "Stage 2: Market Avg");
        job2.setJarByClass(QuantAnalysisDriver.class);

        // Job 2 输入格式：读取 Job 1 的序列文件
        // Job 2 Input Format: Read SequenceFile from Job 1
        job2.setInputFormatClass(SequenceFileInputFormat.class);

        job2.setMapperClass(MarketMapper.class);
        job2.setReducerClass(MarketReducer.class);

        // Job 2 Map 输出类型
        // Job 2 Map Output Types
        job2.setMapOutputKeyClass(LongWritable.class);
        job2.setMapOutputValueClass(FactorArrayWritable.class);

        // Job 2 Reduce 最终输出类型
        // Job 2 Final Output Types
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        // 强制使用 1 个 Reduce 任务，确保只生成一个文件（方便带表头）
        // Force 1 Reduce task to ensure single output file (for header)
        job2.setNumReduceTasks(1);

        // 设置输入输出路径
        // Set paths
        FileInputFormat.addInputPath(job2, new Path(args[1]));
        FileOutputFormat.setOutputPath(job2, new Path(args[2]));

        // 等待 Job 2 完成
        // Wait for Job 2
        return job2.waitForCompletion(true) ? 0 : 1;
    }
}